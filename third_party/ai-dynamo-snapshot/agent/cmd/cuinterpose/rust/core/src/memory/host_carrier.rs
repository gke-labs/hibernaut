// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES.
// Modifications Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

//! The host carrier streams owned GPU allocation bytes to and from an unmounted sidecar
//! file via a reusable MADV_DONTDUMP bounce buffer. Restore failures terminate the
//! process, and CUDA cleanup must never run from Drop or in a fork child.

use super::numa::NumaTarget;
use super::vmm::{Allocation, context_device};
use crate::driver::Context;
use crate::error::{Error, Result};
use cudarc::driver::sys::CUresult::{
    CUDA_ERROR_INVALID_DEVICE, CUDA_ERROR_INVALID_HANDLE, CUDA_ERROR_INVALID_VALUE,
    CUDA_ERROR_NOT_SUPPORTED, CUDA_ERROR_OUT_OF_MEMORY, CUDA_ERROR_UNKNOWN,
};
use cudarc::driver::sys::{
    CU_MEMHOSTREGISTER_PORTABLE, CUdevice_attribute, CUmemAccess_flags, CUmemAccessDesc,
    CUmemAllocationHandleType, CUmemAllocationProp, CUmemLocation, CUmemLocationType,
    CUstream_flags,
};
use cuinterpose_protocol::AllocationId;
use std::collections::BTreeMap;
use std::ffi::{c_char, c_void};
use std::fs::File;
use std::os::fd::{AsRawFd, RawFd};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::time::{Duration, Instant};

const DEFAULT_SIDECAR_WINDOW_MIB: usize = 2048;
const MULTI_RANK_TOTAL_WINDOW_MIB: usize = 4096;
const MIN_MULTI_RANK_WINDOW_MIB: usize = 256;
const MIN_AUTO_CGROUP_WINDOW_MIB: usize = 128;
const MAX_LOCAL_PEER_RANKS: usize = 64;
const MIN_SIDECAR_WINDOW_MIB: usize = 64;
const SIDECAR_IO_BLOCK_BYTES: usize = 16 * 1024 * 1024;
const DEFAULT_DMA_STREAMS: usize = 4;
const MAX_DMA_STREAMS: usize = 16;
const MAX_DMA_SLICE_BYTES: usize = 256 * 1024 * 1024;
const MIN_DMA_SLICE_BYTES: usize = 16 * 1024 * 1024;
const DEFAULT_SIDECAR_READ_THREADS: usize = 4;
const DEFAULT_SIDECAR_WRITE_THREADS: usize = 4;
const MAX_SIDECAR_READ_THREADS: usize = 8;
const MAX_SIDECAR_IO_THREADS: usize = 8;
const DEFAULT_SIDECAR_WRITE_STRIPE_MIB: usize = 256;
const MIN_SIDECAR_WRITE_STRIPE_MIB: usize = 16;
const MAX_SIDECAR_WRITE_STRIPE_MIB: usize = 256;
const MMAP_POPULATE_WRITE_ADVICE: libc::c_int = 23;
const MMAP_POPULATE_SUBCHUNK_BYTES: usize = 2 * 1024 * 1024;
const MMAP_PREFAULT_FAILED_OP: &str = "prefault sidecar carrier mmap subchunk";
const PUNCH_QUEUE_CAPACITY: usize = 16;
const GIB_BYTES: u64 = 1024 * 1024 * 1024;
const MIB_BYTES: u64 = 1024 * 1024;
const DEFAULT_UPLOADER_RESERVE_MIB: u64 = 1024;
const MAX_UPLOADER_RESERVE_MIB: u64 = 65_536;
const DEFAULT_CARRIER_THROTTLE_TIMEOUT_SECS: u64 = 90;
const DEFAULT_CARRIER_THROTTLE_POLL_MS: u64 = 10;
const MIN_CARRIER_THROTTLE_POLL_MS: u64 = 1;
const MAX_CARRIER_THROTTLE_POLL_MS: u64 = 250;
#[cfg(test)]
const CARRIER_THROTTLE_POLL_INTERVAL: Duration = Duration::from_millis(20);
const CARRIER_EMERGENCY_OOM_GUARD_BYTES: u64 = 256 * MIB_BYTES;
const ELASTIC_SCALEUP_NET_HEADROOM_THRESHOLD_BYTES: u64 = 32 * GIB_BYTES;
const LIVE_CGROUP_STAT_FASTPATH_HEADROOM_BYTES: u64 = 192 * GIB_BYTES;

const LOCAL_PEER_RANK_ENV_VARS: [&str; 6] = [
    "LOCAL_WORLD_SIZE",
    "NPROC_PER_NODE",
    "OMPI_COMM_WORLD_LOCAL_SIZE",
    "MPI_LOCALNRANKS",
    "SLURM_LOCAL_TASKS",
    "SLURM_NTASKS_PER_NODE",
];

fn default_sidecar_window_mib_for_peers(peer_count: usize) -> usize {
    if peer_count <= 1 {
        DEFAULT_SIDECAR_WINDOW_MIB
    } else {
        (MULTI_RANK_TOTAL_WINDOW_MIB / peer_count)
            .clamp(MIN_MULTI_RANK_WINDOW_MIB, DEFAULT_SIDECAR_WINDOW_MIB)
    }
}

fn parse_optional_local_peer_count_from_env<F, S>(mut lookup: F) -> Option<usize>
where
    F: FnMut(&str) -> Option<S>,
    S: AsRef<str>,
{
    for key in LOCAL_PEER_RANK_ENV_VARS {
        if let Some(raw) = lookup(key)
            && let Ok(parsed) = raw.as_ref().trim().parse::<usize>()
            && parsed > 0
        {
            return Some(parsed.clamp(1, MAX_LOCAL_PEER_RANKS));
        }
    }
    None
}

#[cfg(test)]
fn parse_local_peer_count_from_env<F, S>(lookup: F) -> usize
where
    F: FnMut(&str) -> Option<S>,
    S: AsRef<str>,
{
    parse_optional_local_peer_count_from_env(lookup).unwrap_or(1)
}

static PEER_FLOOR_WARNED: AtomicBool = AtomicBool::new(false);

fn append_usize_ascii(buf: &mut [u8], pos: &mut usize, mut val: usize) {
    let mut digits = [0u8; 20];
    let mut len = 0usize;
    if val == 0 {
        digits[0] = b'0';
        len = 1;
    } else {
        while val > 0 && len < digits.len() {
            digits[len] = b'0' + (val % 10) as u8;
            val /= 10;
            len += 1;
        }
    }
    while len > 0 && *pos < buf.len() {
        len -= 1;
        buf[*pos] = digits[len];
        *pos += 1;
    }
}

fn append_bytes(buf: &mut [u8], pos: &mut usize, src: &[u8]) {
    let rem = buf.len().saturating_sub(*pos);
    let n = rem.min(src.len());
    buf[*pos..*pos + n].copy_from_slice(&src[..n]);
    *pos += n;
}

// Emit a lock-free, allocation-free warning via raw fd 2 when an explicit peer env var
// under-counts active coordinator GPU peers; application threads may be PTRACE_SEIZE-stopped
// while holding stdio or allocator locks during SaveSidecarAllocations.
fn warn_local_peer_count_floor_once(explicit: usize, dynamic_peers: usize) {
    if PEER_FLOOR_WARNED.swap(true, Ordering::Relaxed) {
        return;
    }
    let mut buf = [0u8; 192];
    let mut pos = 0usize;
    append_bytes(
        &mut buf,
        &mut pos,
        b"cuinterpose: warning: configured local peer count ",
    );
    append_usize_ascii(&mut buf, &mut pos, explicit);
    append_bytes(&mut buf, &mut pos, b" is below ");
    append_usize_ascii(&mut buf, &mut pos, dynamic_peers);
    append_bytes(
        &mut buf,
        &mut pos,
        b" active GPU peers; using effective peer count ",
    );
    append_usize_ascii(&mut buf, &mut pos, dynamic_peers);
    append_bytes(&mut buf, &mut pos, b" to prevent OOM\n");
    let _ = unsafe { libc::write(libc::STDERR_FILENO, buf.as_ptr().cast(), pos) };
}

fn resolve_effective_local_peer_count(
    env_override_peers: Option<usize>,
    dynamic_peers: usize,
) -> usize {
    let explicit = env_override_peers
        .filter(|&v| v > 0)
        .map(|v| v.clamp(1, MAX_LOCAL_PEER_RANKS));
    let dyn_clamped = (dynamic_peers > 0).then(|| dynamic_peers.clamp(1, MAX_LOCAL_PEER_RANKS));
    match (explicit, dyn_clamped) {
        (Some(exp), Some(dyn_p)) => {
            if exp < dyn_p {
                warn_local_peer_count_floor_once(exp, dyn_p);
            }
            exp.max(dyn_p)
        }
        (Some(exp), None) => exp,
        (None, Some(dyn_p)) => dyn_p,
        (None, None) => 1,
    }
}

static DYNAMIC_UPLOADER_RESERVE_BYTES: AtomicU64 = AtomicU64::new(0);
static DYNAMIC_PEER_COUNT: AtomicUsize = AtomicUsize::new(0);

pub(crate) fn reset_or_set_dynamic_peer_count(peers: Option<u32>) {
    match peers.filter(|&v| v > 0) {
        Some(val) => {
            let clamped = (val as usize).clamp(1, MAX_LOCAL_PEER_RANKS);
            DYNAMIC_PEER_COUNT.store(clamped, Ordering::Release);
        }
        None => {
            DYNAMIC_PEER_COUNT.store(0, Ordering::Release);
        }
    }
}

pub(crate) fn set_dynamic_uploader_reserve_mib(mib: Option<u64>) {
    if let Some(val) = mib.filter(|&v| v > 0) {
        let clamped = val.min(MAX_UPLOADER_RESERVE_MIB).saturating_mul(MIB_BYTES);
        DYNAMIC_UPLOADER_RESERVE_BYTES.store(clamped, Ordering::Release);
    }
}

pub(crate) fn reset_or_set_dynamic_uploader_reserve_mib(mib: Option<u64>) {
    match mib.filter(|&v| v > 0) {
        Some(val) => {
            let clamped = val.min(MAX_UPLOADER_RESERVE_MIB).saturating_mul(MIB_BYTES);
            DYNAMIC_UPLOADER_RESERVE_BYTES.store(clamped, Ordering::Release);
        }
        None => {
            DYNAMIC_UPLOADER_RESERVE_BYTES.store(0, Ordering::Release);
        }
    }
}

fn parse_explicit_sidecar_window_override_bytes(raw: Option<&str>) -> Option<usize> {
    raw.and_then(|val| val.trim().parse::<usize>().ok())
        .filter(|&val| val > 0)
        .map(|val| val.max(MIN_SIDECAR_WINDOW_MIB).saturating_mul(1024 * 1024))
}

fn resolve_sidecar_window_bytes(raw: Option<&str>, peer_count: usize) -> usize {
    if let Some(explicit) = parse_explicit_sidecar_window_override_bytes(raw) {
        return explicit;
    }
    default_sidecar_window_mib_for_peers(peer_count)
        .max(MIN_SIDECAR_WINDOW_MIB)
        .saturating_mul(1024 * 1024)
}

fn clamp_auto_sidecar_window_for_cgroup(
    base_window_bytes: usize,
    peer_count: usize,
    cg_avail_bytes: Option<u64>,
) -> usize {
    let Some(cg_avail) = cg_avail_bytes else {
        return base_window_bytes;
    };
    let per_peer_avail = cg_avail / (peer_count.max(1) as u64);
    let quarter_mib = (per_peer_avail / 4) / MIB_BYTES;
    let floor_bytes = if quarter_mib >= MIN_AUTO_CGROUP_WINDOW_MIB as u64 {
        (MIN_AUTO_CGROUP_WINDOW_MIB * 1024 * 1024).min(base_window_bytes)
    } else {
        MIN_DMA_SLICE_BYTES.min(base_window_bytes)
    };
    let quarter_bytes = usize::try_from(quarter_mib)
        .unwrap_or(usize::MAX)
        .saturating_mul(1024 * 1024);
    quarter_bytes.clamp(floor_bytes, base_window_bytes)
}

fn resolve_effective_sidecar_window_bytes(
    explicit_override: Option<usize>,
    peer_count: usize,
    cg_avail_bytes: Option<u64>,
) -> usize {
    if let Some(explicit_bytes) = explicit_override {
        return explicit_bytes;
    }
    let base_window = resolve_sidecar_window_bytes(None, peer_count);
    clamp_auto_sidecar_window_for_cgroup(base_window, peer_count, cg_avail_bytes)
}

fn resolve_elastic_sidecar_window_bytes(
    explicit_override: Option<usize>,
    peer_count: usize,
    host_mem_bytes: Option<(u64, u64)>,
    cg_level: Option<CgroupLevelHeadroom>,
    uploader_reserve_bytes: u64,
) -> usize {
    if let Some(explicit_bytes) = explicit_override {
        return explicit_bytes;
    }
    let Some((mem_total_bytes, mem_avail_bytes)) = host_mem_bytes else {
        return resolve_effective_sidecar_window_bytes(
            None,
            peer_count,
            cg_level.map(CgroupLevelHeadroom::level_headroom),
        );
    };
    let peers_usize = peer_count.clamp(1, MAX_LOCAL_PEER_RANKS);
    let peers = peers_usize as u64;
    let host_reserve =
        compute_carrier_node_reserve_bytes(mem_total_bytes, peer_count, uploader_reserve_bytes);
    let host_net_avail = mem_avail_bytes.saturating_sub(host_reserve);
    let host_pool = ((host_net_avail / 2).max(mem_avail_bytes / 8)).min(mem_avail_bytes / 4);

    let (cg_pool, cg_net_avail) = match cg_level {
        Some(lvl) => {
            let cg_avail = lvl.level_headroom();
            let cg_reserve = compute_carrier_cgroup_reserve_bytes(lvl.memory_max, peer_count);
            let cg_net = cg_avail.saturating_sub(cg_reserve);
            (((cg_net / 2).max(cg_avail / 8)).min(cg_avail / 4), cg_net)
        }
        None => (u64::MAX, u64::MAX),
    };

    let raw_pool = host_pool.min(cg_pool);
    let effective_net_avail = host_net_avail.min(cg_net_avail);
    let effective_pool = if peers_usize <= 1 {
        raw_pool
    } else {
        let base_agg_bytes = (default_sidecar_window_mib_for_peers(peers_usize) as u64)
            .saturating_mul(peers)
            .saturating_mul(MIB_BYTES);
        let elastic_cap_pool =
            if effective_net_avail <= ELASTIC_SCALEUP_NET_HEADROOM_THRESHOLD_BYTES {
                base_agg_bytes
            } else {
                base_agg_bytes.saturating_add(
                    (effective_net_avail - ELASTIC_SCALEUP_NET_HEADROOM_THRESHOLD_BYTES) / 2,
                )
            };
        raw_pool.min(elastic_cap_pool)
    };

    let per_peer_mib = (effective_pool / peers) / MIB_BYTES;
    let max_window_bytes = DEFAULT_SIDECAR_WINDOW_MIB * 1024 * 1024;
    let floor_bytes = MIN_DMA_SLICE_BYTES.min(max_window_bytes);
    let candidate_bytes = usize::try_from(per_peer_mib)
        .unwrap_or(usize::MAX)
        .saturating_mul(1024 * 1024);
    candidate_bytes.clamp(floor_bytes, max_window_bytes)
}

#[cfg(test)]
fn parse_sidecar_window_bytes(raw: Option<&str>) -> usize {
    resolve_sidecar_window_bytes(raw, 1)
}

fn parse_dma_stream_count(raw: Option<&str>) -> usize {
    raw.and_then(|val| val.trim().parse::<usize>().ok())
        .filter(|&val| val > 0)
        .unwrap_or(DEFAULT_DMA_STREAMS)
        .clamp(1, MAX_DMA_STREAMS)
}

fn parse_sidecar_read_threads(raw: Option<&str>) -> usize {
    raw.and_then(|val| val.trim().parse::<usize>().ok())
        .map(|val| val.clamp(1, MAX_SIDECAR_READ_THREADS))
        .unwrap_or(DEFAULT_SIDECAR_READ_THREADS)
}

fn parse_sidecar_write_threads(raw: Option<&str>) -> usize {
    raw.and_then(|val| val.trim().parse::<usize>().ok())
        .filter(|&val| val > 0)
        .map(|val| val.clamp(1, MAX_SIDECAR_IO_THREADS))
        .unwrap_or(DEFAULT_SIDECAR_WRITE_THREADS)
}

fn parse_sidecar_write_stripe_bytes(raw: Option<&str>) -> usize {
    let mib = raw
        .and_then(|val| val.trim().parse::<usize>().ok())
        .filter(|&val| val > 0)
        .map(|val| val.clamp(MIN_SIDECAR_WRITE_STRIPE_MIB, MAX_SIDECAR_WRITE_STRIPE_MIB))
        .unwrap_or(DEFAULT_SIDECAR_WRITE_STRIPE_MIB);
    mib.saturating_mul(1024 * 1024)
}

fn parse_sidecar_double_buffer(raw: Option<&str>) -> bool {
    super::numa::parse_bool_flag(raw, true)
}

fn parse_sidecar_write_mmap(raw: Option<&str>) -> bool {
    super::numa::parse_bool_flag(raw, true)
}

fn parse_explicit_uploader_reserve_override_bytes(raw: Option<&str>) -> Option<u64> {
    raw.and_then(|val| val.trim().parse::<u64>().ok())
        .map(|mib| mib.min(MAX_UPLOADER_RESERVE_MIB).saturating_mul(MIB_BYTES))
}

fn resolve_effective_uploader_reserve_bytes(
    env_override_bytes: Option<u64>,
    dynamic_prepare_bytes: u64,
) -> u64 {
    if let Some(explicit_bytes) = env_override_bytes {
        return explicit_bytes;
    }
    if dynamic_prepare_bytes > 0 {
        return dynamic_prepare_bytes.min(MAX_UPLOADER_RESERVE_MIB * MIB_BYTES);
    }
    DEFAULT_UPLOADER_RESERVE_MIB * MIB_BYTES
}

fn parse_carrier_throttle_timeout(raw: Option<&str>) -> Option<Duration> {
    match raw.and_then(|val| val.trim().parse::<u64>().ok()) {
        Some(0) => None,
        Some(secs) => Some(Duration::from_secs(secs)),
        None => Some(Duration::from_secs(DEFAULT_CARRIER_THROTTLE_TIMEOUT_SECS)),
    }
}

fn parse_carrier_throttle_poll_interval(raw: Option<&str>) -> Duration {
    let ms = raw
        .and_then(|val| val.trim().parse::<u64>().ok())
        .filter(|&val| val > 0)
        .map(|val| val.clamp(MIN_CARRIER_THROTTLE_POLL_MS, MAX_CARRIER_THROTTLE_POLL_MS))
        .unwrap_or(DEFAULT_CARRIER_THROTTLE_POLL_MS);
    Duration::from_millis(ms)
}

fn env_local_peer_count_override() -> Option<usize> {
    static ENV_PEERS: OnceLock<Option<usize>> = OnceLock::new();
    *ENV_PEERS
        .get_or_init(|| parse_optional_local_peer_count_from_env(|key| std::env::var(key).ok()))
}

fn local_peer_count() -> usize {
    resolve_effective_local_peer_count(
        env_local_peer_count_override(),
        DYNAMIC_PEER_COUNT.load(Ordering::Acquire),
    )
}

#[cfg(test)]
pub(crate) fn dynamic_and_effective_local_peer_count_for_test() -> (usize, usize) {
    let dyn_p = DYNAMIC_PEER_COUNT.load(Ordering::Acquire);
    (dyn_p, local_peer_count())
}

fn env_uploader_reserve_override_bytes() -> Option<u64> {
    static ENV_RESERVE: OnceLock<Option<u64>> = OnceLock::new();
    *ENV_RESERVE.get_or_init(|| {
        let raw = std::env::var("CUINTERPOSE_UPLOADER_RESERVE_MIB").ok();
        parse_explicit_uploader_reserve_override_bytes(raw.as_deref())
    })
}

fn uploader_reserve_bytes() -> u64 {
    resolve_effective_uploader_reserve_bytes(
        env_uploader_reserve_override_bytes(),
        DYNAMIC_UPLOADER_RESERVE_BYTES.load(Ordering::Acquire),
    )
}

fn carrier_throttle_timeout() -> Option<Duration> {
    static TIMEOUT: OnceLock<Option<Duration>> = OnceLock::new();
    *TIMEOUT.get_or_init(|| {
        let raw = std::env::var("CUINTERPOSE_CARRIER_THROTTLE_TIMEOUT_SECS").ok();
        parse_carrier_throttle_timeout(raw.as_deref())
    })
}

fn carrier_throttle_poll_interval() -> Duration {
    static POLL_INTERVAL: OnceLock<Duration> = OnceLock::new();
    *POLL_INTERVAL.get_or_init(|| {
        let raw = std::env::var("CUINTERPOSE_CARRIER_THROTTLE_POLL_MS").ok();
        parse_carrier_throttle_poll_interval(raw.as_deref())
    })
}

fn explicit_sidecar_window_override_bytes() -> Option<usize> {
    static WINDOW_OVERRIDE: OnceLock<Option<usize>> = OnceLock::new();
    *WINDOW_OVERRIDE.get_or_init(|| {
        let raw = std::env::var("CUINTERPOSE_SIDECAR_WINDOW_MIB").ok();
        parse_explicit_sidecar_window_override_bytes(raw.as_deref())
    })
}

fn sidecar_window_bytes() -> usize {
    resolve_elastic_sidecar_window_bytes(
        explicit_sidecar_window_override_bytes(),
        local_peer_count(),
        read_live_host_mem_bytes(),
        read_live_tightest_cgroup_level(),
        uploader_reserve_bytes(),
    )
}

fn dma_stream_count() -> usize {
    static STREAMS: OnceLock<usize> = OnceLock::new();
    *STREAMS.get_or_init(|| {
        let raw = std::env::var("CUINTERPOSE_DMA_STREAMS").ok();
        parse_dma_stream_count(raw.as_deref())
    })
}

fn sidecar_read_threads() -> usize {
    static READ_THREADS: OnceLock<usize> = OnceLock::new();
    *READ_THREADS.get_or_init(|| {
        let raw = std::env::var("CUINTERPOSE_SIDECAR_READ_THREADS").ok();
        parse_sidecar_read_threads(raw.as_deref())
    })
}

fn sidecar_write_threads() -> usize {
    static WRITE_THREADS: OnceLock<usize> = OnceLock::new();
    *WRITE_THREADS.get_or_init(|| {
        let raw = std::env::var("CUINTERPOSE_SIDECAR_WRITE_THREADS").ok();
        parse_sidecar_write_threads(raw.as_deref())
    })
}

fn sidecar_write_stripe_bytes() -> usize {
    static WRITE_STRIPE: OnceLock<usize> = OnceLock::new();
    *WRITE_STRIPE.get_or_init(|| {
        let raw = std::env::var("CUINTERPOSE_SIDECAR_WRITE_STRIPE_MIB").ok();
        parse_sidecar_write_stripe_bytes(raw.as_deref())
    })
}

fn sidecar_double_buffer_enabled() -> bool {
    static DOUBLE_BUFFER: OnceLock<bool> = OnceLock::new();
    *DOUBLE_BUFFER.get_or_init(|| {
        let raw = std::env::var("CUINTERPOSE_SIDECAR_DOUBLE_BUFFER").ok();
        parse_sidecar_double_buffer(raw.as_deref())
    })
}

fn sidecar_write_mmap_enabled() -> bool {
    static WRITE_MMAP: OnceLock<bool> = OnceLock::new();
    *WRITE_MMAP.get_or_init(|| {
        let raw = std::env::var("CUINTERPOSE_SIDECAR_WRITE_MMAP").ok();
        parse_sidecar_write_mmap(raw.as_deref())
    })
}

fn plan_sidecar_bounce_buffers(
    window_limit: usize,
    max_group_bytes: usize,
    page_size: usize,
    double_buffer: bool,
) -> (usize, usize) {
    if !double_buffer {
        let single_window = window_limit.max(MIN_DMA_SLICE_BYTES);
        let bounce_len = max_group_bytes.min(single_window);
        return (bounce_len, page_size);
    }
    let half_window = (window_limit / 2).max(MIN_DMA_SLICE_BYTES);
    let bounce_len = max_group_bytes.min(half_window);
    let second_len = if max_group_bytes > bounce_len {
        bounce_len
    } else {
        page_size
    };
    (bounce_len, second_len)
}

fn os_page_size() -> usize {
    let raw = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
    if raw > 0 { raw as usize } else { 4096 }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct SidecarSlice {
    dev_addr: u64,
    file_offset: u64,
    len: usize,
}

type DeviceGroupKey = (Option<usize>, usize, i32);

fn resolve_device_numa_map<F>(
    allocations: &[AllocationContent],
    mut numa_for_device: F,
) -> BTreeMap<i32, Option<usize>>
where
    F: FnMut(i32) -> Option<usize>,
{
    let mut map = BTreeMap::new();
    for allocation in allocations {
        if allocation.properties.location.type_ != CUmemLocationType::CU_MEM_LOCATION_TYPE_HOST_NUMA
        {
            let dev = allocation.properties.location.id;
            map.entry(dev).or_insert_with(|| numa_for_device(dev));
        }
    }
    map
}

fn device_group_key(
    allocation: &AllocationContent,
    device_numa: &BTreeMap<i32, Option<usize>>,
) -> DeviceGroupKey {
    let dev = allocation.properties.location.id;
    let numa = match device_numa.get(&dev) {
        Some(&resolved) => resolved,
        None => super::numa::numa_node_for_device_opt(dev),
    };
    (numa, allocation.context, dev)
}

fn ordered_sidecar_indices_with_numa(
    allocations: &[AllocationContent],
    device_numa: &BTreeMap<i32, Option<usize>>,
) -> Vec<usize> {
    let mut indices: Vec<usize> = (0..allocations.len()).collect();
    indices.sort_by(|&a, &b| {
        let lhs = &allocations[a];
        let rhs = &allocations[b];
        let lhs_is_dev =
            lhs.properties.location.type_ != CUmemLocationType::CU_MEM_LOCATION_TYPE_HOST_NUMA;
        let rhs_is_dev =
            rhs.properties.location.type_ != CUmemLocationType::CU_MEM_LOCATION_TYPE_HOST_NUMA;
        let lhs_numa = if lhs_is_dev {
            device_group_key(lhs, device_numa).0
        } else {
            None
        };
        let rhs_numa = if rhs_is_dev {
            device_group_key(rhs, device_numa).0
        } else {
            None
        };
        (
            lhs_is_dev,
            lhs_numa,
            lhs.context,
            lhs.properties.location.id,
            lhs.id,
        )
            .cmp(&(
                rhs_is_dev,
                rhs_numa,
                rhs.context,
                rhs.properties.location.id,
                rhs.id,
            ))
    });
    indices
}

#[cfg(test)]
fn ordered_sidecar_indices(allocations: &[AllocationContent]) -> Vec<usize> {
    let device_numa = resolve_device_numa_map(allocations, super::numa::numa_node_for_device_opt);
    ordered_sidecar_indices_with_numa(allocations, &device_numa)
}

fn split_sidecar_slices(
    segments: &[(u64, u64, usize)],
    slice_max: usize,
) -> Result<Vec<SidecarSlice>> {
    let chunk_limit = slice_max.max(4096);
    let mut slices = Vec::with_capacity(segments.len());
    for &(dev_base, file_base, total_len) in segments {
        let mut offset = 0usize;
        while offset < total_len {
            let len = (total_len - offset).min(chunk_limit);
            let dev_addr = dev_base
                .checked_add(offset as u64)
                .ok_or(CUDA_ERROR_INVALID_VALUE)?;
            let file_offset = file_base
                .checked_add(offset as u64)
                .ok_or(CUDA_ERROR_INVALID_VALUE)?;
            slices.push(SidecarSlice {
                dev_addr,
                file_offset,
                len,
            });
            offset += len;
        }
    }
    Ok(slices)
}

fn batch_sidecar_slices(slices: &[SidecarSlice], window: usize) -> Vec<&[SidecarSlice]> {
    let mut batches = Vec::new();
    let mut start = 0usize;
    while start < slices.len() {
        let mut end = start;
        let mut bytes = 0usize;
        while end < slices.len() {
            let next_len = slices[end].len;
            if end > start && bytes.saturating_add(next_len) > window {
                break;
            }
            if end > start {
                let prev = slices[end - 1];
                if prev.file_offset.saturating_add(prev.len as u64) != slices[end].file_offset {
                    break;
                }
            }
            bytes = bytes.saturating_add(next_len);
            end += 1;
        }
        batches.push(&slices[start..end]);
        start = end;
    }
    batches
}

fn pwrite_all_at(fd: RawFd, mut buf: &[u8], mut offset: u64, action: &'static str) -> Result<()> {
    while !buf.is_empty() {
        let off = libc::off_t::try_from(offset).map_err(|_| CUDA_ERROR_OUT_OF_MEMORY)?;
        let written = unsafe { libc::pwrite(fd, buf.as_ptr().cast(), buf.len(), off) };
        if written < 0 {
            let err = std::io::Error::last_os_error();
            if err.kind() == std::io::ErrorKind::Interrupted {
                continue;
            }
            return Err(Error::io(action, err));
        }
        if written == 0 {
            return Err(Error::io(
                action,
                std::io::Error::new(
                    std::io::ErrorKind::WriteZero,
                    "failed to write whole buffer",
                ),
            ));
        }
        let n = written as usize;
        buf = &buf[n..];
        offset = offset
            .checked_add(n as u64)
            .ok_or(CUDA_ERROR_OUT_OF_MEMORY)?;
    }
    Ok(())
}

fn pread_exact_at(
    fd: RawFd,
    mut dst: &mut [u8],
    mut offset: u64,
    action: &'static str,
) -> Result<()> {
    while !dst.is_empty() {
        let off = libc::off_t::try_from(offset).map_err(|_| CUDA_ERROR_OUT_OF_MEMORY)?;
        let read_bytes = unsafe { libc::pread(fd, dst.as_mut_ptr().cast(), dst.len(), off) };
        if read_bytes < 0 {
            let err = std::io::Error::last_os_error();
            if err.kind() == std::io::ErrorKind::Interrupted {
                continue;
            }
            return Err(Error::io(action, err));
        }
        if read_bytes == 0 {
            return Err(Error::io(
                action,
                std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "failed to fill whole buffer",
                ),
            ));
        }
        let n = read_bytes as usize;
        dst = &mut dst[n..];
        offset = offset
            .checked_add(n as u64)
            .ok_or(CUDA_ERROR_OUT_OF_MEMORY)?;
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct CarrierHeadroomSnapshot {
    is_tmpfs: bool,
    mem_total_bytes: u64,
    mem_avail_bytes: u64,
    total_fs_bytes: u64,
    avail_fs_bytes: u64,
    cgroup_limit_bytes: Option<u64>,
    cgroup_current_bytes: u64,
    cgroup_reclaimable_file_bytes: u64,
    carrier_allocated_bytes: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CarrierThrottleDecision {
    AllowFastPath,
    AllowProgressFloor,
    ThrottleWait,
}

#[derive(Clone, Copy, Debug)]
struct CarrierThrottlePolicy {
    peer_count: usize,
    uploader_reserve_bytes: u64,
    timeout: Option<Duration>,
}

fn compute_carrier_node_reserve_bytes(
    mem_total_bytes: u64,
    peer_count: usize,
    uploader_reserve_bytes: u64,
) -> u64 {
    let peers = peer_count.clamp(1, MAX_LOCAL_PEER_RANKS) as u64;
    let base_node_reserve = (mem_total_bytes / 20).clamp(3 * GIB_BYTES, 16 * GIB_BYTES);
    let overshoot_reserve = peers
        .saturating_mul(MAX_DMA_SLICE_BYTES as u64)
        .saturating_add(uploader_reserve_bytes);
    base_node_reserve
        .max(overshoot_reserve)
        .min((16 * GIB_BYTES).max(overshoot_reserve))
}

fn compute_carrier_tmpfs_floor_bytes(total_fs_bytes: u64) -> u64 {
    (total_fs_bytes / 20)
        .max(4 * GIB_BYTES)
        .min(total_fs_bytes / 4)
}

fn compute_carrier_cgroup_reserve_bytes(memory_max: u64, peer_count: usize) -> u64 {
    let peers = peer_count.clamp(1, MAX_LOCAL_PEER_RANKS) as u64;
    peers
        .saturating_mul(MAX_DMA_SLICE_BYTES as u64)
        .saturating_add(512 * MIB_BYTES)
        .max(GIB_BYTES)
        .min(memory_max / 4)
}

fn carrier_progress_floor_bytes(peer_count: usize) -> u64 {
    if peer_count >= 4 {
        256 * MIB_BYTES
    } else {
        512 * MIB_BYTES
    }
}

fn evaluate_carrier_slice_headroom(
    snap: &CarrierHeadroomSnapshot,
    slice_bytes: usize,
    peer_count: usize,
    uploader_reserve_bytes: u64,
) -> CarrierThrottleDecision {
    if !snap.is_tmpfs || slice_bytes == 0 {
        return CarrierThrottleDecision::AllowFastPath;
    }
    let slice_u64 = slice_bytes as u64;
    let node_reserve = compute_carrier_node_reserve_bytes(
        snap.mem_total_bytes,
        peer_count,
        uploader_reserve_bytes,
    );
    let fs_floor = compute_carrier_tmpfs_floor_bytes(snap.total_fs_bytes);

    let node_ok = snap.mem_avail_bytes >= node_reserve.saturating_add(slice_u64);
    let fs_ok = snap.avail_fs_bytes >= fs_floor.saturating_add(slice_u64);
    let (cgroup_ok, cgroup_avail_opt) = match snap.cgroup_limit_bytes {
        Some(memory_max) => {
            let effective_used = snap
                .cgroup_current_bytes
                .saturating_sub(snap.cgroup_reclaimable_file_bytes);
            let cg_avail = memory_max.saturating_sub(effective_used);
            let cg_reserve = compute_carrier_cgroup_reserve_bytes(memory_max, peer_count);
            (
                cg_avail >= cg_reserve.saturating_add(slice_u64),
                Some(cg_avail),
            )
        }
        None => (true, None),
    };

    if node_ok && fs_ok && cgroup_ok {
        return CarrierThrottleDecision::AllowFastPath;
    }

    let progress_floor = carrier_progress_floor_bytes(peer_count);
    let hard_guard = slice_u64.saturating_add(CARRIER_EMERGENCY_OOM_GUARD_BYTES);
    let hard_ok = snap.mem_avail_bytes > hard_guard
        && snap.avail_fs_bytes > hard_guard
        && cgroup_avail_opt.is_none_or(|cg_avail| cg_avail > hard_guard);
    if snap.carrier_allocated_bytes < progress_floor && hard_ok {
        CarrierThrottleDecision::AllowProgressFloor
    } else {
        CarrierThrottleDecision::ThrottleWait
    }
}

fn can_use_tmpfs_mmap_for_stripe(
    snap: &CarrierHeadroomSnapshot,
    decision: CarrierThrottleDecision,
    slice_bytes: usize,
    peer_count: usize,
) -> bool {
    if !snap.is_tmpfs || slice_bytes == 0 || decision != CarrierThrottleDecision::AllowFastPath {
        return false;
    }
    let peers = peer_count.clamp(1, MAX_LOCAL_PEER_RANKS) as u64;
    let peer_stripes = peers.saturating_mul(slice_bytes as u64);
    let safe_fs_margin =
        compute_carrier_tmpfs_floor_bytes(snap.total_fs_bytes).max(512 * MIB_BYTES);
    let safe_mem_margin = (2 * GIB_BYTES).min(snap.mem_total_bytes / 8);
    snap.avail_fs_bytes >= peer_stripes.saturating_add(safe_fs_margin)
        && snap.mem_avail_bytes >= peer_stripes.saturating_add(safe_mem_margin)
}

fn wait_for_carrier_slice_headroom_and_mode_with_poll<SampleFn, SleepFn>(
    slice_bytes: usize,
    policy: CarrierThrottlePolicy,
    poll_interval: Duration,
    mut sample_fn: SampleFn,
    mut sleep_fn: SleepFn,
) -> Result<(Duration, bool)>
where
    SampleFn: FnMut() -> Option<CarrierHeadroomSnapshot>,
    SleepFn: FnMut(Duration),
{
    if slice_bytes == 0 {
        return Ok((Duration::ZERO, false));
    }
    let Some(max_wait) = policy.timeout else {
        let mmap_ok = sample_fn().is_some_and(|snap| {
            let dec = evaluate_carrier_slice_headroom(
                &snap,
                slice_bytes,
                policy.peer_count,
                policy.uploader_reserve_bytes,
            );
            can_use_tmpfs_mmap_for_stripe(&snap, dec, slice_bytes, policy.peer_count)
        });
        return Ok((Duration::ZERO, mmap_ok));
    };
    let effective_poll = poll_interval.max(Duration::from_millis(MIN_CARRIER_THROTTLE_POLL_MS));
    let mut waited = Duration::ZERO;
    loop {
        let Some(snap) = sample_fn() else {
            return Ok((waited, false));
        };
        let decision = evaluate_carrier_slice_headroom(
            &snap,
            slice_bytes,
            policy.peer_count,
            policy.uploader_reserve_bytes,
        );
        match decision {
            CarrierThrottleDecision::AllowFastPath
            | CarrierThrottleDecision::AllowProgressFloor => {
                let mmap_ok =
                    can_use_tmpfs_mmap_for_stripe(&snap, decision, slice_bytes, policy.peer_count);
                return Ok((waited, mmap_ok));
            }
            CarrierThrottleDecision::ThrottleWait => {
                if waited >= max_wait {
                    return Err(Error::io(
                        "tmpfs carrier headroom stall timeout",
                        std::io::Error::from(std::io::ErrorKind::TimedOut),
                    ));
                }
                let step = effective_poll.min(max_wait.saturating_sub(waited));
                sleep_fn(step);
                waited += step;
            }
        }
    }
}

#[cfg(test)]
fn wait_for_carrier_slice_headroom_with_poll<SampleFn, SleepFn>(
    slice_bytes: usize,
    policy: CarrierThrottlePolicy,
    poll_interval: Duration,
    sample_fn: SampleFn,
    sleep_fn: SleepFn,
) -> Result<Duration>
where
    SampleFn: FnMut() -> Option<CarrierHeadroomSnapshot>,
    SleepFn: FnMut(Duration),
{
    wait_for_carrier_slice_headroom_and_mode_with_poll(
        slice_bytes,
        policy,
        poll_interval,
        sample_fn,
        sleep_fn,
    )
    .map(|(waited, _)| waited)
}

#[cfg(test)]
fn wait_for_carrier_slice_headroom_with<SampleFn, SleepFn>(
    slice_bytes: usize,
    policy: CarrierThrottlePolicy,
    sample_fn: SampleFn,
    sleep_fn: SleepFn,
) -> Result<Duration>
where
    SampleFn: FnMut() -> Option<CarrierHeadroomSnapshot>,
    SleepFn: FnMut(Duration),
{
    wait_for_carrier_slice_headroom_with_poll(
        slice_bytes,
        policy,
        CARRIER_THROTTLE_POLL_INTERVAL,
        sample_fn,
        sleep_fn,
    )
}

fn read_small_file_cstr(path: *const c_char, out: &mut [u8]) -> Option<usize> {
    let fd = unsafe { libc::open(path, libc::O_RDONLY | libc::O_CLOEXEC) };
    if fd < 0 {
        return None;
    }
    let mut total = 0usize;
    while total < out.len() {
        let rc = unsafe { libc::read(fd, out[total..].as_mut_ptr().cast(), out.len() - total) };
        if rc < 0 {
            let err = std::io::Error::last_os_error();
            if err.kind() == std::io::ErrorKind::Interrupted {
                continue;
            }
            let _ = unsafe { libc::close(fd) };
            return None;
        }
        if rc == 0 {
            break;
        }
        total += rc as usize;
    }
    let _ = unsafe { libc::close(fd) };
    Some(total)
}

fn trim_ascii_bytes(mut slice: &[u8]) -> &[u8] {
    while let Some((&first, rest)) = slice.split_first() {
        if first.is_ascii_whitespace() {
            slice = rest;
        } else {
            break;
        }
    }
    while let Some((&last, rest)) = slice.split_last() {
        if last.is_ascii_whitespace() {
            slice = rest;
        } else {
            break;
        }
    }
    slice
}

fn parse_ascii_u64_bytes(raw: &[u8]) -> Option<u64> {
    let trimmed = trim_ascii_bytes(raw);
    if trimmed.is_empty() {
        return None;
    }
    let mut val = 0u64;
    for &b in trimmed {
        if !b.is_ascii_digit() {
            return None;
        }
        val = val.checked_mul(10)?.checked_add(u64::from(b - b'0'))?;
    }
    Some(val)
}

fn parse_meminfo_kb_value(rest: &[u8]) -> Option<u64> {
    let trimmed = trim_ascii_bytes(rest);
    let digit_len = trimmed.iter().take_while(|b| b.is_ascii_digit()).count();
    if digit_len == 0 {
        return None;
    }
    parse_ascii_u64_bytes(&trimmed[..digit_len])
}

fn parse_meminfo_total_and_avail_bytes(raw: &[u8]) -> Option<(u64, u64)> {
    let mut total_kb: Option<u64> = None;
    let mut avail_kb: Option<u64> = None;
    let mut free_kb = 0u64;
    let mut cached_kb = 0u64;
    let mut has_free_or_cached = false;

    for line in raw.split(|&b| b == b'\n') {
        if let Some(rest) = line.strip_prefix(b"MemTotal:") {
            total_kb = parse_meminfo_kb_value(rest);
        } else if let Some(rest) = line.strip_prefix(b"MemAvailable:") {
            avail_kb = parse_meminfo_kb_value(rest);
        } else if let Some(rest) = line.strip_prefix(b"MemFree:") {
            if let Some(v) = parse_meminfo_kb_value(rest) {
                free_kb = v;
                has_free_or_cached = true;
            }
        } else if let Some(rest) = line.strip_prefix(b"Cached:")
            && let Some(v) = parse_meminfo_kb_value(rest)
        {
            cached_kb = v;
            has_free_or_cached = true;
        }
    }

    let total = total_kb.filter(|&v| v > 0)?.saturating_mul(1024);
    let avail = match avail_kb {
        Some(v) => v.saturating_mul(1024),
        None if has_free_or_cached => free_kb.saturating_add(cached_kb).saturating_mul(1024),
        None => return None,
    };
    Some((total, avail))
}

fn extract_cgroup_v2_rel_path(proc_self_cgroup: &[u8]) -> Option<&[u8]> {
    for line in proc_self_cgroup.split(|&b| b == b'\n') {
        if let Some(rest) = line.strip_prefix(b"0::") {
            let mut trimmed = trim_ascii_bytes(rest);
            while let Some(stripped) = trimmed.strip_prefix(b"/") {
                trimmed = stripped;
            }
            while let Some(stripped) = trimmed.strip_suffix(b"/") {
                trimmed = stripped;
            }
            if trimmed.is_empty()
                || trimmed
                    .split(|&b| b == b'/')
                    .any(|seg| seg.is_empty() || seg == b"." || seg == b"..")
            {
                return None;
            }
            return Some(trimmed);
        }
    }
    None
}

fn build_cgroup_leaf_cpath(
    root: &[u8],
    rel: &[u8],
    leaf: &[u8],
    out: &mut [u8; 512],
) -> Option<()> {
    let mut pos = 0usize;
    let push = |buf: &mut [u8; 512], pos: &mut usize, part: &[u8]| -> Option<()> {
        let end = pos.checked_add(part.len())?;
        if end >= buf.len() {
            return None;
        }
        buf[*pos..end].copy_from_slice(part);
        *pos = end;
        Some(())
    };
    push(out, &mut pos, root)?;
    if !root.ends_with(b"/") {
        push(out, &mut pos, b"/")?;
    }
    if !rel.is_empty() {
        push(out, &mut pos, rel)?;
        push(out, &mut pos, b"/")?;
    }
    push(out, &mut pos, leaf)?;
    out[pos] = 0;
    Some(())
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct CgroupLevelHeadroom {
    memory_max: u64,
    memory_current: u64,
    reclaimable_file: u64,
}

impl CgroupLevelHeadroom {
    fn effective_used(self) -> u64 {
        self.memory_current.saturating_sub(self.reclaimable_file)
    }

    fn level_headroom(self) -> u64 {
        self.memory_max.saturating_sub(self.effective_used())
    }
}

const MAX_MAPPED_FILE_RESERVE_BYTES: u64 = 256 * MIB_BYTES;

#[derive(Clone, Copy, Default)]
struct CgroupMemoryFileStats {
    inactive_file: u64,
    active_file: u64,
    file_mapped: u64,
    file_dirty: u64,
    file_writeback: u64,
}

impl CgroupMemoryFileStats {
    fn reclaimable_bytes(self) -> u64 {
        self.inactive_file
            .saturating_add(self.active_file)
            .saturating_sub(self.file_dirty.saturating_add(self.file_writeback))
            .saturating_sub(self.file_mapped.min(MAX_MAPPED_FILE_RESERVE_BYTES))
    }
}

fn parse_cgroup_memory_stat_line(line: &[u8], stats: &mut CgroupMemoryFileStats) {
    let trimmed = trim_ascii_bytes(line);
    if let Some(rest) = trimmed.strip_prefix(b"inactive_file")
        && rest.first().is_some_and(u8::is_ascii_whitespace)
    {
        if let Some(v) = parse_ascii_u64_bytes(rest) {
            stats.inactive_file = v;
        }
    } else if let Some(rest) = trimmed.strip_prefix(b"active_file")
        && rest.first().is_some_and(u8::is_ascii_whitespace)
    {
        if let Some(v) = parse_ascii_u64_bytes(rest) {
            stats.active_file = v;
        }
    } else if let Some(rest) = trimmed.strip_prefix(b"file_mapped")
        && rest.first().is_some_and(u8::is_ascii_whitespace)
    {
        if let Some(v) = parse_ascii_u64_bytes(rest) {
            stats.file_mapped = v;
        }
    } else if let Some(rest) = trimmed.strip_prefix(b"file_dirty")
        && rest.first().is_some_and(u8::is_ascii_whitespace)
    {
        if let Some(v) = parse_ascii_u64_bytes(rest) {
            stats.file_dirty = v;
        }
    } else if let Some(rest) = trimmed.strip_prefix(b"file_writeback")
        && rest.first().is_some_and(u8::is_ascii_whitespace)
        && let Some(v) = parse_ascii_u64_bytes(rest)
    {
        stats.file_writeback = v;
    }
}

#[cfg(test)]
fn parse_cgroup_memory_stat_reclaimable_bytes(raw: &[u8]) -> u64 {
    let mut stats = CgroupMemoryFileStats::default();
    for line in raw.split(|&b| b == b'\n') {
        parse_cgroup_memory_stat_line(line, &mut stats);
    }
    stats.reclaimable_bytes()
}

fn read_cgroup_reclaimable_file_cstr(path: *const c_char) -> u64 {
    let fd = unsafe { libc::open(path, libc::O_RDONLY | libc::O_CLOEXEC) };
    if fd < 0 {
        return 0;
    }
    let mut buf = [0u8; 4096];
    let mut carry = 0usize;
    let mut skip_oversized_line = false;
    let mut stats = CgroupMemoryFileStats::default();
    loop {
        let rc = unsafe { libc::read(fd, buf[carry..].as_mut_ptr().cast(), buf.len() - carry) };
        if rc < 0 {
            let err = std::io::Error::last_os_error();
            if err.kind() == std::io::ErrorKind::Interrupted {
                continue;
            }
            let _ = unsafe { libc::close(fd) };
            return 0;
        }
        if rc == 0 {
            if carry > 0 && !skip_oversized_line {
                parse_cgroup_memory_stat_line(&buf[..carry], &mut stats);
            }
            break;
        }
        let valid = carry + (rc as usize);
        let mut start = 0usize;
        while let Some(rel_nl) = buf[start..valid].iter().position(|&b| b == b'\n') {
            let end = start + rel_nl;
            if !skip_oversized_line {
                parse_cgroup_memory_stat_line(&buf[start..end], &mut stats);
            }
            skip_oversized_line = false;
            start = end + 1;
        }
        let rem = valid - start;
        if rem == buf.len() {
            skip_oversized_line = true;
            carry = 0;
        } else {
            if start > 0 && rem > 0 {
                buf.copy_within(start..valid, 0);
            }
            carry = rem;
        }
    }
    let _ = unsafe { libc::close(fd) };
    stats.reclaimable_bytes()
}

fn read_cgroup_level_at_dir_with_stat_threshold(
    root: &[u8],
    rel: &[u8],
    stat_threshold_bytes: Option<u64>,
) -> Option<CgroupLevelHeadroom> {
    let mut path_buf = [0u8; 512];
    let mut val_buf = [0u8; 64];

    build_cgroup_leaf_cpath(root, rel, b"memory.max", &mut path_buf)?;
    let max_len = read_small_file_cstr(path_buf.as_ptr().cast::<c_char>(), &mut val_buf)?;
    let max_trimmed = trim_ascii_bytes(&val_buf[..max_len]);
    if max_trimmed.is_empty() || max_trimmed == b"max" {
        return None;
    }
    let memory_max = parse_ascii_u64_bytes(max_trimmed).filter(|&v| v > 0)?;

    build_cgroup_leaf_cpath(root, rel, b"memory.current", &mut path_buf)?;
    let memory_current = read_small_file_cstr(path_buf.as_ptr().cast::<c_char>(), &mut val_buf)
        .and_then(|n| parse_ascii_u64_bytes(&val_buf[..n]))
        .unwrap_or(0);

    let raw_headroom = memory_max.saturating_sub(memory_current);
    let need_stat = stat_threshold_bytes.is_none_or(|thresh| raw_headroom < thresh);
    let reclaimable_file = if need_stat
        && build_cgroup_leaf_cpath(root, rel, b"memory.stat", &mut path_buf).is_some()
    {
        read_cgroup_reclaimable_file_cstr(path_buf.as_ptr().cast::<c_char>())
    } else {
        0
    };

    Some(CgroupLevelHeadroom {
        memory_max,
        memory_current,
        reclaimable_file,
    })
}

fn read_tightest_cgroup_level_from_root_with_stat_threshold(
    cgroup_root: &[u8],
    proc_self_cgroup: Option<&[u8]>,
    stat_threshold_bytes: Option<u64>,
) -> Option<CgroupLevelHeadroom> {
    let mut best: Option<CgroupLevelHeadroom> = None;
    let mut consider = |cand: Option<CgroupLevelHeadroom>| {
        if let Some(c) = cand {
            let replace = match best {
                Some(b) => c.level_headroom() < b.level_headroom(),
                None => true,
            };
            if replace {
                best = Some(c);
            }
        }
    };

    if let Some(mut cur) = proc_self_cgroup.and_then(extract_cgroup_v2_rel_path) {
        loop {
            consider(read_cgroup_level_at_dir_with_stat_threshold(
                cgroup_root,
                cur,
                stat_threshold_bytes,
            ));
            let Some(slash) = cur.iter().rposition(|&b| b == b'/') else {
                break;
            };
            cur = &cur[..slash];
            if cur.is_empty() {
                break;
            }
        }
    }
    consider(read_cgroup_level_at_dir_with_stat_threshold(
        cgroup_root,
        b"",
        stat_threshold_bytes,
    ));
    best
}

#[cfg(test)]
fn read_tightest_cgroup_level_from_root(
    cgroup_root: &[u8],
    proc_self_cgroup: Option<&[u8]>,
) -> Option<CgroupLevelHeadroom> {
    read_tightest_cgroup_level_from_root_with_stat_threshold(cgroup_root, proc_self_cgroup, None)
}

#[cfg(test)]
fn read_tightest_cgroup_headroom_from_root(
    cgroup_root: &[u8],
    proc_self_cgroup: Option<&[u8]>,
) -> Option<(u64, u64)> {
    read_tightest_cgroup_level_from_root(cgroup_root, proc_self_cgroup)
        .map(|lvl| (lvl.memory_max, lvl.effective_used()))
}

#[cfg(test)]
fn read_min_cgroup_available_bytes_from_root(
    cgroup_root: &[u8],
    proc_self_cgroup: Option<&[u8]>,
) -> Option<u64> {
    read_tightest_cgroup_level_from_root(cgroup_root, proc_self_cgroup)
        .map(CgroupLevelHeadroom::level_headroom)
}

fn read_live_host_mem_bytes() -> Option<(u64, u64)> {
    let mut meminfo_buf = [0u8; 4096];
    let meminfo_len = read_small_file_cstr(c"/proc/meminfo".as_ptr(), &mut meminfo_buf)?;
    parse_meminfo_total_and_avail_bytes(&meminfo_buf[..meminfo_len])
}

fn read_live_tightest_cgroup_level() -> Option<CgroupLevelHeadroom> {
    let mut proc_cg_buf = [0u8; 512];
    let proc_cg_len = read_small_file_cstr(c"/proc/self/cgroup".as_ptr(), &mut proc_cg_buf);
    let proc_cg_opt = proc_cg_len.map(|n| &proc_cg_buf[..n]);
    read_tightest_cgroup_level_from_root_with_stat_threshold(
        b"/sys/fs/cgroup",
        proc_cg_opt,
        Some(LIVE_CGROUP_STAT_FASTPATH_HEADROOM_BYTES),
    )
}

#[allow(
    clippy::unnecessary_cast,
    reason = "statfs f_type varies across targets"
)]
fn sample_live_carrier_headroom(fd: RawFd) -> Option<CarrierHeadroomSnapshot> {
    let mut stfs = unsafe { std::mem::zeroed::<libc::statfs>() };
    if unsafe { libc::fstatfs(fd, &mut stfs) } != 0 {
        return None;
    }
    if (stfs.f_type as i64) != (libc::TMPFS_MAGIC as i64) {
        return Some(CarrierHeadroomSnapshot {
            is_tmpfs: false,
            mem_total_bytes: 0,
            mem_avail_bytes: 0,
            total_fs_bytes: 0,
            avail_fs_bytes: 0,
            cgroup_limit_bytes: None,
            cgroup_current_bytes: 0,
            cgroup_reclaimable_file_bytes: 0,
            carrier_allocated_bytes: 0,
        });
    }
    let bsize = u64::try_from(stfs.f_bsize).ok().filter(|&b| b > 0)?;
    let total_fs_bytes = stfs.f_blocks.saturating_mul(bsize);
    let avail_fs_bytes = stfs.f_bavail.saturating_mul(bsize);

    let mut st = unsafe { std::mem::zeroed::<libc::stat>() };
    if unsafe { libc::fstat(fd, &mut st) } != 0 {
        return None;
    }
    let carrier_allocated_bytes = u64::try_from(st.st_blocks).unwrap_or(0).saturating_mul(512);

    let (mem_total_bytes, mem_avail_bytes) = read_live_host_mem_bytes()?;
    let (cgroup_limit_bytes, cgroup_current_bytes, cgroup_reclaimable_file_bytes) =
        match read_live_tightest_cgroup_level() {
            Some(lvl) => (
                Some(lvl.memory_max),
                lvl.memory_current,
                lvl.reclaimable_file,
            ),
            None => (None, 0, 0),
        };

    Some(CarrierHeadroomSnapshot {
        is_tmpfs: true,
        mem_total_bytes,
        mem_avail_bytes,
        total_fs_bytes,
        avail_fs_bytes,
        cgroup_limit_bytes,
        cgroup_current_bytes,
        cgroup_reclaimable_file_bytes,
        carrier_allocated_bytes,
    })
}

fn sleep_without_alloc(dur: Duration) {
    if dur.is_zero() {
        return;
    }
    let Ok(tv_sec) = libc::time_t::try_from(dur.as_secs()) else {
        return;
    };
    let mut req = libc::timespec {
        tv_sec,
        tv_nsec: libc::c_long::from(dur.subsec_nanos()),
    };
    let mut rem = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    while unsafe { libc::nanosleep(&req, &mut rem) } != 0 {
        let err = std::io::Error::last_os_error();
        if err.kind() != std::io::ErrorKind::Interrupted {
            break;
        }
        req = rem;
    }
}

fn wait_for_carrier_slice_headroom_and_mode(
    fd: RawFd,
    slice_bytes: usize,
) -> Result<(Duration, bool)> {
    let policy = CarrierThrottlePolicy {
        peer_count: local_peer_count(),
        uploader_reserve_bytes: uploader_reserve_bytes(),
        timeout: carrier_throttle_timeout(),
    };
    wait_for_carrier_slice_headroom_and_mode_with_poll(
        slice_bytes,
        policy,
        carrier_throttle_poll_interval(),
        || sample_live_carrier_headroom(fd),
        sleep_without_alloc,
    )
}

fn wait_for_carrier_slice_headroom(fd: RawFd, slice_bytes: usize) -> Result<Duration> {
    wait_for_carrier_slice_headroom_and_mode(fd, slice_bytes).map(|(waited, _)| waited)
}

fn write_all_at_raw(
    fd: RawFd,
    watermark_fd: Option<RawFd>,
    mut data: &[u8],
    mut offset: u64,
) -> Result<Duration> {
    let mut throttled = Duration::ZERO;
    while !data.is_empty() {
        let slice_len = data.len().min(MAX_DMA_SLICE_BYTES);
        throttled += wait_for_carrier_slice_headroom(fd, slice_len)?;
        let mut slice_rem = &data[..slice_len];
        while !slice_rem.is_empty() {
            let step = slice_rem.len().min(SIDECAR_IO_BLOCK_BYTES);
            pwrite_all_at(fd, &slice_rem[..step], offset, "write sidecar carrier")?;
            slice_rem = &slice_rem[step..];
            offset = offset
                .checked_add(step as u64)
                .ok_or(CUDA_ERROR_OUT_OF_MEMORY)?;
            if let Some(wm_fd) = watermark_fd {
                pwrite_all_at(wm_fd, &offset.to_le_bytes(), 0, "write sidecar watermark")?;
            }
        }
        data = &data[slice_len..];
    }
    Ok(throttled)
}

fn write_slice_at_raw(fd: RawFd, mut data: &[u8], mut offset: u64) -> Result<()> {
    while !data.is_empty() {
        let step = data.len().min(SIDECAR_IO_BLOCK_BYTES);
        pwrite_all_at(fd, &data[..step], offset, "write sidecar carrier")?;
        data = &data[step..];
        offset = offset
            .checked_add(step as u64)
            .ok_or(CUDA_ERROR_OUT_OF_MEMORY)?;
    }
    Ok(())
}

fn read_exact_at_raw(fd: RawFd, mut dst: &mut [u8], mut offset: u64) -> Result<()> {
    while !dst.is_empty() {
        let step = dst.len().min(SIDECAR_IO_BLOCK_BYTES);
        pread_exact_at(fd, &mut dst[..step], offset, "read sidecar carrier")?;
        dst = &mut dst[step..];
        offset = offset
            .checked_add(step as u64)
            .ok_or(CUDA_ERROR_OUT_OF_MEMORY)?;
    }
    Ok(())
}

fn write_all_at_chunked(
    file: &File,
    watermark: Option<&File>,
    data: &[u8],
    offset: u64,
) -> Result<Duration> {
    write_all_at_raw(
        file.as_raw_fd(),
        watermark.map(AsRawFd::as_raw_fd),
        data,
        offset,
    )
}

fn read_exact_at_chunked(file: &File, dst: &mut [u8], offset: u64) -> Result<()> {
    read_exact_at_raw(file.as_raw_fd(), dst, offset)
}

fn punch_file_hole_raw(fd: RawFd, offset: u64, len: u64, page_size: usize) {
    let align = page_size.max(4096) as u64;
    let Some(aligned_start) = offset.checked_next_multiple_of(align) else {
        return;
    };
    let end = (offset.saturating_add(len) / align) * align;
    if end <= aligned_start {
        return;
    }
    let Ok(off_i64) = libc::off_t::try_from(aligned_start) else {
        return;
    };
    let Ok(len_i64) = libc::off_t::try_from(end - aligned_start) else {
        return;
    };
    let _ = unsafe {
        libc::fallocate(
            fd,
            libc::FALLOC_FL_PUNCH_HOLE | libc::FALLOC_FL_KEEP_SIZE,
            off_i64,
            len_i64,
        )
    };
}

fn punch_file_hole(file: &File, offset: u64, len: u64, page_size: usize) {
    punch_file_hole_raw(file.as_raw_fd(), offset, len, page_size);
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct ReadSubrange {
    buf_ptr: usize,
    len: usize,
    file_offset: u64,
}

fn split_parallel_read_ranges(
    buf_ptr: usize,
    total_len: usize,
    file_offset: u64,
    reader_count: usize,
    page_size: usize,
) -> Result<([ReadSubrange; MAX_SIDECAR_READ_THREADS], usize)> {
    let mut out = [ReadSubrange::default(); MAX_SIDECAR_READ_THREADS];
    if total_len == 0 {
        return Ok((out, 0));
    }
    let align = page_size.max(4096);
    let workers = reader_count.clamp(1, MAX_SIDECAR_READ_THREADS);
    if workers == 1 || total_len <= align {
        out[0] = ReadSubrange {
            buf_ptr,
            len: total_len,
            file_offset,
        };
        return Ok((out, 1));
    }
    let raw_chunk = total_len.div_ceil(workers);
    let chunk = raw_chunk
        .checked_next_multiple_of(align)
        .unwrap_or(raw_chunk)
        .max(align);
    let mut cursor = 0usize;
    let mut count = 0usize;
    while cursor < total_len && count < workers {
        let remaining = total_len - cursor;
        let sub_len = if count + 1 == workers {
            remaining
        } else {
            remaining.min(chunk)
        };
        let sub_ptr = buf_ptr
            .checked_add(cursor)
            .ok_or(CUDA_ERROR_INVALID_VALUE)?;
        let sub_off = file_offset
            .checked_add(cursor as u64)
            .ok_or(CUDA_ERROR_INVALID_VALUE)?;
        out[count] = ReadSubrange {
            buf_ptr: sub_ptr,
            len: sub_len,
            file_offset: sub_off,
        };
        cursor += sub_len;
        count += 1;
    }
    Ok((out, count))
}

#[derive(Clone, Copy)]
enum SidecarReaderTask {
    WriteSlice {
        fd: RawFd,
        buf_ptr: usize,
        len: usize,
        file_offset: u64,
        numa: Option<NumaTarget>,
    },
    CopyMmap {
        dst_ptr: usize,
        src_ptr: usize,
        len: usize,
        page_size: usize,
        numa: Option<NumaTarget>,
    },
    ReadSlice {
        fd: RawFd,
        buf_ptr: usize,
        len: usize,
        file_offset: u64,
        numa: Option<NumaTarget>,
    },
}

struct SidecarReaderSlotState {
    pending: Option<SidecarReaderTask>,
    completed: Option<Result<Duration>>,
    shutdown: bool,
}

struct SidecarReaderSlot {
    tid: AtomicU32,
    mutex: Mutex<SidecarReaderSlotState>,
    work_ready: Condvar,
    work_done: Condvar,
}

#[derive(Clone, Copy)]
struct SidecarSaveBatchTask {
    fd: RawFd,
    watermark_fd: Option<RawFd>,
    buf_ptr: usize,
    len: usize,
    file_offset: u64,
    page_size: usize,
    write_threads: usize,
    stripe_bytes: usize,
    allow_tmpfs_mmap: bool,
    numa: Option<NumaTarget>,
}

struct SidecarSaveCoordState {
    pending: Option<SidecarSaveBatchTask>,
    completed: Option<Result<Duration>>,
    shutdown: bool,
}

struct SidecarSaveCoordSlot {
    tid: AtomicU32,
    mutex: Mutex<SidecarSaveCoordState>,
    work_ready: Condvar,
    work_done: Condvar,
}

fn dispatch_worker_slots(
    slots: &[Arc<SidecarReaderSlot>],
    tasks: &[SidecarReaderTask],
) -> Result<usize> {
    assert!(tasks.len() <= slots.len());
    let mut dispatched = 0usize;
    for (slot, &task) in slots.iter().zip(tasks.iter()) {
        let mut state = match slot.mutex.lock() {
            Ok(guard) => guard,
            Err(_) => {
                let _ = wait_worker_slots(slots, dispatched)?;
                return Err(Error::from(CUDA_ERROR_UNKNOWN));
            }
        };
        state.completed = None;
        state.pending = Some(task);
        drop(state);
        slot.work_ready.notify_one();
        dispatched += 1;
    }
    Ok(dispatched)
}

fn wait_worker_slots(slots: &[Arc<SidecarReaderSlot>], active_count: usize) -> Result<Duration> {
    let mut first_err: Option<Error> = None;
    let mut throttled_total = Duration::ZERO;
    for slot in slots.iter().take(active_count) {
        let res = {
            let mut state = match slot.mutex.lock() {
                Ok(guard) => guard,
                // Never unwind while a background thread may still access bounce memory.
                Err(_) => std::process::abort(),
            };
            while state.completed.is_none() {
                state = match slot.work_done.wait(state) {
                    Ok(guard) => guard,
                    Err(_) => std::process::abort(),
                };
            }
            state.completed.take().unwrap()
        };
        match res {
            Ok(throttled) => throttled_total += throttled,
            Err(err) => {
                if first_err.is_none() {
                    first_err = Some(err);
                }
            }
        }
    }
    match first_err {
        Some(err) => Err(err),
        None => Ok(throttled_total),
    }
}

fn ftruncate_retry_eintr(fd: RawFd, len: libc::off_t) -> bool {
    loop {
        if unsafe { libc::ftruncate(fd, len) } == 0 {
            return true;
        }
        if std::io::Error::last_os_error().kind() != std::io::ErrorKind::Interrupted {
            return false;
        }
    }
}

#[derive(Clone, Copy)]
struct SidecarStripeWindow {
    buf_ptr: usize,
    file_off: u64,
    len: usize,
    end_off: u64,
}

#[cfg(test)]
static TEST_FORCE_MADVISE_ERRNO: AtomicU32 = AtomicU32::new(0);
#[cfg(test)]
static TEST_SLOW_NONZERO_WORKERS_MS: AtomicU64 = AtomicU64::new(0);
#[cfg(test)]
static TEST_WORKER_JOIN_COUNTER: AtomicUsize = AtomicUsize::new(0);

fn call_madvise_populate_write(addr: *mut libc::c_void, len: usize) -> Result<()> {
    loop {
        #[cfg(test)]
        {
            let forced = TEST_FORCE_MADVISE_ERRNO.load(Ordering::Acquire);
            if forced != 0 {
                return Err(Error::io(
                    MMAP_PREFAULT_FAILED_OP,
                    std::io::Error::from_raw_os_error(forced as i32),
                ));
            }
        }
        let rc = unsafe { libc::madvise(addr, len, MMAP_POPULATE_WRITE_ADVICE) };
        if rc == 0 {
            return Ok(());
        }
        let err = std::io::Error::last_os_error();
        if err.kind() == std::io::ErrorKind::Interrupted {
            continue;
        }
        return Err(Error::io(MMAP_PREFAULT_FAILED_OP, err));
    }
}

fn is_mmap_prefault_error(err: &Error) -> bool {
    matches!(
        err,
        Error::Io { operation, .. } if *operation == MMAP_PREFAULT_FAILED_OP
    )
}

fn copy_to_shared_mmap_populated(
    dst_ptr: usize,
    src_ptr: usize,
    len: usize,
    page_size: usize,
) -> Result<()> {
    if len == 0 {
        return Ok(());
    }
    let align = page_size.max(4096);
    if !dst_ptr.is_multiple_of(align) || !len.is_multiple_of(align) {
        return Err(Error::io(
            MMAP_PREFAULT_FAILED_OP,
            std::io::Error::from_raw_os_error(libc::EINVAL),
        ));
    }
    // Populate and copy in 2 MiB sub-chunks matching both tmpfs PMD hugepages (huge=always)
    // and per-core L2 cache capacity, so zeroed shmem pages stay cache-resident during memcpy
    // while guaranteeing no byte is ever stored before MADV_POPULATE_WRITE succeeds.
    let subchunk = MMAP_POPULATE_SUBCHUNK_BYTES.max(align);
    let mut offset = 0usize;
    while offset < len {
        let step = (len - offset).min(subchunk);
        let sub_dst = (dst_ptr + offset) as *mut libc::c_void;
        let sub_src = (src_ptr + offset) as *const u8;
        call_madvise_populate_write(sub_dst, step)?;
        // SAFETY: `call_madvise_populate_write` returned `Ok(())` for `[sub_dst .. sub_dst + step)`,
        // pinning allocated and memcg-charged shmem pages in the carrier file before any store,
        // and `[sub_src .. sub_src + step)` is a disjoint sub-slice of `&BounceBuffer` valid until
        // `wait_worker_slots` joins all dispatched workers.
        unsafe {
            std::ptr::copy_nonoverlapping(sub_src, sub_dst.cast::<u8>(), step);
        }
        offset += step;
    }
    Ok(())
}

fn try_write_stripe_via_tmpfs_mmap(
    slots: &[Arc<SidecarReaderSlot>],
    task: SidecarSaveBatchTask,
    win: SidecarStripeWindow,
    writers: usize,
) -> Option<Result<()>> {
    let align = task.page_size.max(4096);
    if !task.allow_tmpfs_mmap
        || task.watermark_fd.is_none()
        || !win.file_off.is_multiple_of(align as u64)
        || !win.len.is_multiple_of(align)
    {
        return None;
    }
    let Ok(map_off) = libc::off_t::try_from(win.file_off) else {
        return None;
    };
    let Ok(end_off) = libc::off_t::try_from(win.end_off) else {
        return None;
    };
    if !ftruncate_retry_eintr(task.fd, end_off) {
        return None;
    }
    let raw_map = unsafe {
        libc::mmap(
            std::ptr::null_mut(),
            win.len,
            libc::PROT_WRITE,
            libc::MAP_SHARED,
            task.fd,
            map_off,
        )
    };
    if raw_map == libc::MAP_FAILED {
        let _ = ftruncate_retry_eintr(task.fd, map_off);
        return None;
    }

    let copy_res = (|| -> Result<()> {
        let (subranges, sub_count) =
            split_parallel_read_ranges(win.buf_ptr, win.len, 0, writers, align)?;
        let dst_base = raw_map as usize;
        let mut tasks = [SidecarReaderTask::CopyMmap {
            dst_ptr: 0,
            src_ptr: 0,
            len: 0,
            page_size: align,
            numa: None,
        }; MAX_SIDECAR_IO_THREADS];
        for (dst_task, sub) in tasks.iter_mut().zip(subranges[..sub_count].iter()) {
            let rel_off = usize::try_from(sub.file_offset).map_err(|_| CUDA_ERROR_INVALID_VALUE)?;
            let dst_ptr = dst_base
                .checked_add(rel_off)
                .ok_or(CUDA_ERROR_INVALID_VALUE)?;
            *dst_task = SidecarReaderTask::CopyMmap {
                dst_ptr,
                src_ptr: sub.buf_ptr,
                len: sub.len,
                page_size: align,
                numa: task.numa,
            };
        }
        let active = dispatch_worker_slots(slots, &tasks[..sub_count])?;
        let _ = wait_worker_slots(slots, active)?;
        Ok(())
    })();

    // Unmap unconditionally after all dispatched workers have joined in `wait_worker_slots`
    // and before advancing `watermark_fd`, so no worker holds a raw pointer and no VMA maps
    // `[stripe_off, stripe_end)` once live upload hole-punching observes the watermark.
    let unmap_rc = unsafe { libc::munmap(raw_map, win.len) };
    if let Err(err) = copy_res {
        let _ = ftruncate_retry_eintr(task.fd, map_off);
        if is_mmap_prefault_error(&err) {
            return None;
        }
        return Some(Err(err));
    }
    if unmap_rc != 0 {
        return Some(Err(Error::io(
            "munmap sidecar carrier stripe",
            std::io::Error::last_os_error(),
        )));
    }
    Some(Ok(()))
}

fn write_parallel_with_slots<H>(
    slots: &[Arc<SidecarReaderSlot>],
    task: SidecarSaveBatchTask,
    mut headroom_fn: H,
) -> Result<Duration>
where
    H: FnMut(RawFd, usize) -> Result<(Duration, bool)>,
{
    if task.len == 0 {
        return Ok(Duration::ZERO);
    }
    let min_stripe = task.page_size.max(4096);
    let stripe_cap = task.stripe_bytes.max(min_stripe);
    let writers = task
        .write_threads
        .clamp(1, slots.len().clamp(1, MAX_SIDECAR_IO_THREADS));
    let mut throttled_total = Duration::ZERO;
    let mut cursor = 0usize;
    while cursor < task.len {
        let stripe_len = (task.len - cursor).min(stripe_cap);
        let stripe_ptr = task
            .buf_ptr
            .checked_add(cursor)
            .ok_or(CUDA_ERROR_INVALID_VALUE)?;
        let stripe_off = task
            .file_offset
            .checked_add(cursor as u64)
            .ok_or(CUDA_ERROR_OUT_OF_MEMORY)?;
        let stripe_end = stripe_off
            .checked_add(stripe_len as u64)
            .ok_or(CUDA_ERROR_OUT_OF_MEMORY)?;

        // Evaluate cgroup and host headroom strictly once on the stripe coordinator thread
        // before waking parallel workers so K threads never evaluate headroom concurrently.
        let (waited, mmap_headroom_ok) = headroom_fn(task.fd, stripe_len)?;
        throttled_total += waited;

        let win = SidecarStripeWindow {
            buf_ptr: stripe_ptr,
            file_off: stripe_off,
            len: stripe_len,
            end_off: stripe_end,
        };
        let used_mmap = if mmap_headroom_ok {
            match try_write_stripe_via_tmpfs_mmap(slots, task, win, writers) {
                Some(res) => {
                    res?;
                    true
                }
                None => false,
            }
        } else {
            false
        };

        if !used_mmap {
            let (subranges, sub_count) = split_parallel_read_ranges(
                stripe_ptr,
                stripe_len,
                stripe_off,
                writers,
                task.page_size,
            )?;
            let mut tasks = [SidecarReaderTask::WriteSlice {
                fd: task.fd,
                buf_ptr: 0,
                len: 0,
                file_offset: 0,
                numa: None,
            }; MAX_SIDECAR_IO_THREADS];
            for (dst_task, sub) in tasks.iter_mut().zip(subranges[..sub_count].iter()) {
                *dst_task = SidecarReaderTask::WriteSlice {
                    fd: task.fd,
                    buf_ptr: sub.buf_ptr,
                    len: sub.len,
                    file_offset: sub.file_offset,
                    numa: task.numa,
                };
            }
            let active = dispatch_worker_slots(slots, &tasks[..sub_count])?;
            let _ = wait_worker_slots(slots, active)?;
        }

        if let Some(wm_fd) = task.watermark_fd {
            pwrite_all_at(
                wm_fd,
                &stripe_end.to_le_bytes(),
                0,
                "write sidecar watermark",
            )?;
        }
        cursor += stripe_len;
    }
    Ok(throttled_total)
}

#[derive(Clone, Copy, Default)]
struct PunchJob {
    fd: RawFd,
    offset: u64,
    len: u64,
    page_size: usize,
    numa: Option<NumaTarget>,
}

struct PunchQueueState {
    ring: [PunchJob; PUNCH_QUEUE_CAPACITY],
    head: usize,
    count: usize,
    in_flight: bool,
    accumulated: Duration,
    shutdown: bool,
}

struct SidecarPunchSlot {
    tid: AtomicU32,
    mutex: Mutex<PunchQueueState>,
    work_ready: Condvar,
    space_or_idle: Condvar,
}

type PunchFn = fn(RawFd, u64, u64, usize);

/// Pre-spawned persistent background worker pool (`cuinterpose-io0..N-1`,
/// `cuinterpose-sav`, and `cuinterpose-pnc`) created at `cuInit` time so sidecar
/// ping-pong DMA, multi-threaded `pwrite64` / `pread64`, and decoupled background hole
/// punching never call `pthread_create` or allocate TLS/heap memory while application
/// threads are stopped under `PTRACE_SEIZE`.
pub(crate) struct SidecarIoWorker {
    readers: Arc<Vec<Arc<SidecarReaderSlot>>>,
    save_coord: Arc<SidecarSaveCoordSlot>,
    punch: Arc<SidecarPunchSlot>,
    read_threads: usize,
    write_threads: usize,
    write_stripe_bytes: usize,
    allow_tmpfs_mmap: bool,
}

impl SidecarIoWorker {
    pub(crate) fn spawn() -> Result<Self> {
        Self::spawn_with_rw_options(
            sidecar_read_threads(),
            sidecar_write_threads(),
            sidecar_write_stripe_bytes(),
            sidecar_write_mmap_enabled(),
            punch_file_hole_raw,
        )
    }

    #[cfg(test)]
    fn spawn_with_options(reader_count: usize, punch_fn: PunchFn) -> Result<Self> {
        Self::spawn_with_rw_options(
            reader_count,
            reader_count,
            DEFAULT_SIDECAR_WRITE_STRIPE_MIB * 1024 * 1024,
            true,
            punch_fn,
        )
    }

    fn spawn_with_rw_options(
        read_threads: usize,
        write_threads: usize,
        write_stripe_bytes: usize,
        allow_tmpfs_mmap: bool,
        punch_fn: PunchFn,
    ) -> Result<Self> {
        let _ = env_local_peer_count_override();
        let _ = env_uploader_reserve_override_bytes();
        let _ = carrier_throttle_timeout();
        let _ = carrier_throttle_poll_interval();
        let _ = explicit_sidecar_window_override_bytes();
        let _ = dma_stream_count();
        let _ = sidecar_double_buffer_enabled();
        let _ = sidecar_write_mmap_enabled();
        let read_count = read_threads.clamp(1, MAX_SIDECAR_READ_THREADS);
        let write_count = write_threads.clamp(1, MAX_SIDECAR_IO_THREADS);
        let count = read_count.max(write_count);
        let stripe_bytes = write_stripe_bytes.clamp(
            MIN_SIDECAR_WRITE_STRIPE_MIB * 1024 * 1024,
            MAX_SIDECAR_WRITE_STRIPE_MIB * 1024 * 1024,
        );
        let punch = Arc::new(SidecarPunchSlot {
            tid: AtomicU32::new(0),
            mutex: Mutex::new(PunchQueueState {
                ring: [PunchJob::default(); PUNCH_QUEUE_CAPACITY],
                head: 0,
                count: 0,
                in_flight: false,
                accumulated: Duration::ZERO,
                shutdown: false,
            }),
            work_ready: Condvar::new(),
            space_or_idle: Condvar::new(),
        });
        let mut reader_slots = Vec::with_capacity(count);

        for idx in 0..count {
            let slot = Arc::new(SidecarReaderSlot {
                tid: AtomicU32::new(0),
                mutex: Mutex::new(SidecarReaderSlotState {
                    pending: None,
                    completed: None,
                    shutdown: false,
                }),
                work_ready: Condvar::new(),
                work_done: Condvar::new(),
            });
            let worker_slot = Arc::clone(&slot);
            std::thread::Builder::new()
                .name(format!("cuinterpose-io{idx}"))
                .spawn(move || {
                    worker_slot
                        .tid
                        .store(crate::runtime::current_tid(), Ordering::Release);
                    std::hint::black_box(vec![0u8; 64]);
                    loop {
                        let task = {
                            let Ok(mut state) = worker_slot.mutex.lock() else {
                                return;
                            };
                            while state.pending.is_none() && !state.shutdown {
                                let Ok(guard) = worker_slot.work_ready.wait(state) else {
                                    return;
                                };
                                state = guard;
                            }
                            if state.shutdown && state.pending.is_none() {
                                return;
                            }
                            match state.pending.take() {
                                Some(task) => task,
                                None => continue,
                            }
                        };
                        let outcome = match task {
                            SidecarReaderTask::WriteSlice {
                                fd,
                                buf_ptr,
                                len,
                                file_offset,
                                numa,
                            } => {
                                let _numa_guard =
                                    numa.and_then(super::numa::bind_current_thread_to_target);
                                // SAFETY: each active writer receives a strictly disjoint
                                // `[buf_ptr .. buf_ptr + len)` sub-slice of `&BounceBuffer`,
                                // and the stripe coordinator blocks in `wait_worker_slots`
                                // until every dispatched writer publishes `completed`.
                                let data = unsafe {
                                    std::slice::from_raw_parts(buf_ptr as *const u8, len)
                                };
                                write_slice_at_raw(fd, data, file_offset).map(|()| Duration::ZERO)
                            }
                            SidecarReaderTask::CopyMmap {
                                dst_ptr,
                                src_ptr,
                                len,
                                page_size,
                                numa,
                            } => {
                                let _numa_guard =
                                    numa.and_then(super::numa::bind_current_thread_to_target);
                                copy_to_shared_mmap_populated(dst_ptr, src_ptr, len, page_size)
                                    .map(|()| Duration::ZERO)
                            }
                            SidecarReaderTask::ReadSlice {
                                fd,
                                buf_ptr,
                                len,
                                file_offset,
                                numa,
                            } => {
                                let _numa_guard =
                                    numa.and_then(super::numa::bind_current_thread_to_target);
                                // SAFETY: each active reader receives a strictly disjoint
                                // `[buf_ptr .. buf_ptr + len)` sub-slice of the exclusive
                                // `&mut BounceBuffer`, and the caller blocks until every
                                // dispatched reader publishes `completed`.
                                let dst = unsafe {
                                    std::slice::from_raw_parts_mut(buf_ptr as *mut u8, len)
                                };
                                read_exact_at_raw(fd, dst, file_offset).map(|()| Duration::ZERO)
                            }
                        };
                        #[cfg(test)]
                        {
                            let slow_ms = TEST_SLOW_NONZERO_WORKERS_MS.load(Ordering::Acquire);
                            if slow_ms > 0 && idx > 0 {
                                std::thread::sleep(Duration::from_millis(slow_ms));
                            }
                            TEST_WORKER_JOIN_COUNTER.fetch_add(1, Ordering::AcqRel);
                        }
                        let Ok(mut state) = worker_slot.mutex.lock() else {
                            return;
                        };
                        state.completed = Some(outcome);
                        worker_slot.work_done.notify_one();
                    }
                })
                .map_err(|err| Error::io("start sidecar I/O worker", err))?;
            reader_slots.push(slot);
        }

        let readers = Arc::new(reader_slots);
        let save_coord = Arc::new(SidecarSaveCoordSlot {
            tid: AtomicU32::new(0),
            mutex: Mutex::new(SidecarSaveCoordState {
                pending: None,
                completed: None,
                shutdown: false,
            }),
            work_ready: Condvar::new(),
            work_done: Condvar::new(),
        });
        let save_coord_worker = Arc::clone(&save_coord);
        let save_readers = Arc::clone(&readers);
        if let Err(err) = std::thread::Builder::new()
            .name("cuinterpose-sav".into())
            .spawn(move || {
                save_coord_worker
                    .tid
                    .store(crate::runtime::current_tid(), Ordering::Release);
                std::hint::black_box(vec![0u8; 64]);
                loop {
                    let task = {
                        let Ok(mut state) = save_coord_worker.mutex.lock() else {
                            return;
                        };
                        while state.pending.is_none() && !state.shutdown {
                            let Ok(guard) = save_coord_worker.work_ready.wait(state) else {
                                return;
                            };
                            state = guard;
                        }
                        if state.shutdown && state.pending.is_none() {
                            return;
                        }
                        match state.pending.take() {
                            Some(task) => task,
                            None => continue,
                        }
                    };
                    let _numa_guard = task
                        .numa
                        .and_then(super::numa::bind_current_thread_to_target);
                    let outcome = write_parallel_with_slots(
                        &save_readers,
                        task,
                        wait_for_carrier_slice_headroom_and_mode,
                    );
                    drop(_numa_guard);
                    let Ok(mut state) = save_coord_worker.mutex.lock() else {
                        return;
                    };
                    state.completed = Some(outcome);
                    save_coord_worker.work_done.notify_one();
                }
            })
        {
            for slot in readers.iter() {
                if let Ok(mut state) = slot.mutex.lock() {
                    state.shutdown = true;
                    slot.work_ready.notify_one();
                }
            }
            return Err(Error::io("start sidecar save coordinator", err));
        }

        let punch_worker_slot = Arc::clone(&punch);
        if let Err(err) = std::thread::Builder::new()
            .name("cuinterpose-pnc".into())
            .spawn(move || {
                punch_worker_slot
                    .tid
                    .store(crate::runtime::current_tid(), Ordering::Release);
                std::hint::black_box(vec![0u8; 64]);
                loop {
                    let job = {
                        let Ok(mut state) = punch_worker_slot.mutex.lock() else {
                            return;
                        };
                        while state.count == 0 && !state.shutdown {
                            let Ok(guard) = punch_worker_slot.work_ready.wait(state) else {
                                return;
                            };
                            state = guard;
                        }
                        if state.count == 0 && state.shutdown {
                            return;
                        }
                        let head = state.head;
                        let job = state.ring[head];
                        state.head = (head + 1) % PUNCH_QUEUE_CAPACITY;
                        state.count -= 1;
                        state.in_flight = true;
                        punch_worker_slot.space_or_idle.notify_all();
                        job
                    };
                    let _numa_guard = job
                        .numa
                        .and_then(super::numa::bind_current_thread_to_target);
                    let start = Instant::now();
                    punch_fn(job.fd, job.offset, job.len, job.page_size);
                    let elapsed = start.elapsed();
                    drop(_numa_guard);

                    let Ok(mut state) = punch_worker_slot.mutex.lock() else {
                        return;
                    };
                    state.in_flight = false;
                    state.accumulated += elapsed;
                    if state.count == 0 {
                        punch_worker_slot.space_or_idle.notify_all();
                    }
                }
            })
        {
            for slot in readers.iter() {
                if let Ok(mut state) = slot.mutex.lock() {
                    state.shutdown = true;
                    slot.work_ready.notify_one();
                }
            }
            if let Ok(mut state) = save_coord.mutex.lock() {
                state.shutdown = true;
                save_coord.work_ready.notify_one();
            }
            return Err(Error::io("start sidecar hole-punch worker", err));
        }

        Ok(Self {
            readers,
            save_coord,
            punch,
            read_threads: read_count,
            write_threads: write_count,
            write_stripe_bytes: stripe_bytes,
            allow_tmpfs_mmap,
        })
    }

    pub(crate) fn collect_worker_tids(&self, out: &mut Vec<u32>, deadline: Instant) {
        for slot in self.readers.iter() {
            let tid = crate::runtime::wait_for_tid_slot(&slot.tid, deadline);
            if tid != 0 {
                out.push(tid);
            }
        }
        let stid = crate::runtime::wait_for_tid_slot(&self.save_coord.tid, deadline);
        if stid != 0 {
            out.push(stid);
        }
        let ptid = crate::runtime::wait_for_tid_slot(&self.punch.tid, deadline);
        if ptid != 0 {
            out.push(ptid);
        }
    }

    fn dispatch_readers(&self, tasks: &[SidecarReaderTask]) -> Result<usize> {
        dispatch_worker_slots(&self.readers, tasks)
    }

    fn wait_readers(&self, active_count: usize) -> Result<Duration> {
        wait_worker_slots(&self.readers, active_count)
    }

    fn write_parallel(
        &self,
        io: SidecarIoOpts<'_>,
        buf_ptr: usize,
        len: usize,
        file_offset: u64,
        numa: Option<NumaTarget>,
    ) -> Result<Duration> {
        let _numa_guard = numa.and_then(super::numa::bind_current_thread_to_target);
        write_parallel_with_slots(
            &self.readers,
            SidecarSaveBatchTask {
                fd: io.file.as_raw_fd(),
                watermark_fd: io.watermark.map(AsRawFd::as_raw_fd),
                buf_ptr,
                len,
                file_offset,
                page_size: io.page_size,
                write_threads: self.write_threads,
                stripe_bytes: self.write_stripe_bytes,
                allow_tmpfs_mmap: self.allow_tmpfs_mmap,
                numa,
            },
            wait_for_carrier_slice_headroom_and_mode,
        )
    }

    fn run_save_concurrent<F>(
        &self,
        save_task: SidecarSaveBatchTask,
        dma_fn: F,
    ) -> Result<(Duration, Duration, Duration)>
    where
        F: FnOnce() -> Result<()>,
    {
        {
            let mut state = match self.save_coord.mutex.lock() {
                Ok(guard) => guard,
                Err(_) => return Err(Error::from(CUDA_ERROR_UNKNOWN)),
            };
            state.completed = None;
            state.pending = Some(save_task);
        }
        self.save_coord.work_ready.notify_one();

        let dma_start = Instant::now();
        let dma_res = dma_fn();
        let step_dma = dma_start.elapsed();

        let wait_start = Instant::now();
        let io_res = {
            let mut state = match self.save_coord.mutex.lock() {
                Ok(guard) => guard,
                // Never unwind while cuinterpose-sav or I/O workers access bounce memory.
                Err(_) => std::process::abort(),
            };
            while state.completed.is_none() {
                state = match self.save_coord.work_done.wait(state) {
                    Ok(guard) => guard,
                    Err(_) => std::process::abort(),
                };
            }
            state.completed.take().unwrap()
        };
        let step_io_wait = wait_start.elapsed();

        dma_res?;
        let step_throttled = io_res?;
        Ok((step_dma, step_io_wait, step_throttled))
    }

    fn read_parallel(
        &self,
        fd: RawFd,
        buf_ptr: usize,
        len: usize,
        file_offset: u64,
        page_size: usize,
        numa: Option<NumaTarget>,
    ) -> Result<()> {
        let (subranges, sub_count) =
            split_parallel_read_ranges(buf_ptr, len, file_offset, self.read_threads, page_size)?;
        if sub_count == 0 {
            return Ok(());
        }
        let mut tasks = [SidecarReaderTask::ReadSlice {
            fd,
            buf_ptr: 0,
            len: 0,
            file_offset: 0,
            numa: None,
        }; MAX_SIDECAR_READ_THREADS];
        for (dst_task, sub) in tasks.iter_mut().zip(subranges[..sub_count].iter()) {
            *dst_task = SidecarReaderTask::ReadSlice {
                fd,
                buf_ptr: sub.buf_ptr,
                len: sub.len,
                file_offset: sub.file_offset,
                numa,
            };
        }
        let active = self.dispatch_readers(&tasks[..sub_count])?;
        let _ = self.wait_readers(active)?;
        Ok(())
    }

    fn run_load_concurrent<F>(
        &self,
        fd: RawFd,
        page_size: usize,
        read_next: Option<(usize, usize, u64)>,
        numa: Option<NumaTarget>,
        dma_fn: F,
    ) -> Result<(Duration, Duration)>
    where
        F: FnOnce() -> Result<()>,
    {
        let active = if let Some((buf_ptr, len, file_offset)) = read_next {
            let (subranges, sub_count) = split_parallel_read_ranges(
                buf_ptr,
                len,
                file_offset,
                self.read_threads,
                page_size,
            )?;
            let mut tasks = [SidecarReaderTask::ReadSlice {
                fd,
                buf_ptr: 0,
                len: 0,
                file_offset: 0,
                numa: None,
            }; MAX_SIDECAR_READ_THREADS];
            for (dst_task, sub) in tasks.iter_mut().zip(subranges[..sub_count].iter()) {
                *dst_task = SidecarReaderTask::ReadSlice {
                    fd,
                    buf_ptr: sub.buf_ptr,
                    len: sub.len,
                    file_offset: sub.file_offset,
                    numa,
                };
            }
            self.dispatch_readers(&tasks[..sub_count])?
        } else {
            0
        };

        let dma_start = Instant::now();
        let dma_res = dma_fn();
        let step_dma = dma_start.elapsed();

        let wait_start = Instant::now();
        let io_res = self.wait_readers(active);
        let step_io_wait = wait_start.elapsed();

        dma_res?;
        let _ = io_res?;
        Ok((step_dma, step_io_wait))
    }

    fn enqueue_punch(
        &self,
        fd: RawFd,
        offset: u64,
        len: u64,
        page_size: usize,
        numa: Option<NumaTarget>,
    ) {
        let Ok(mut state) = self.punch.mutex.lock() else {
            return;
        };
        while state.count == PUNCH_QUEUE_CAPACITY && !state.shutdown {
            let Ok(guard) = self.punch.space_or_idle.wait(state) else {
                return;
            };
            state = guard;
        }
        if state.shutdown {
            return;
        }
        let tail = (state.head + state.count) % PUNCH_QUEUE_CAPACITY;
        state.ring[tail] = PunchJob {
            fd,
            offset,
            len,
            page_size,
            numa,
        };
        state.count += 1;
        drop(state);
        self.punch.work_ready.notify_one();
    }

    fn flush_punches(&self) -> Duration {
        let Ok(mut state) = self.punch.mutex.lock() else {
            return Duration::ZERO;
        };
        while (state.count > 0 || state.in_flight) && !state.shutdown {
            let Ok(guard) = self.punch.space_or_idle.wait(state) else {
                return Duration::ZERO;
            };
            state = guard;
        }
        std::mem::take(&mut state.accumulated)
    }
}

impl Drop for SidecarIoWorker {
    fn drop(&mut self) {
        if let Ok(mut state) = self.save_coord.mutex.lock() {
            state.shutdown = true;
            self.save_coord.work_ready.notify_one();
        }
        for slot in self.readers.iter() {
            if let Ok(mut state) = slot.mutex.lock() {
                state.shutdown = true;
                slot.work_ready.notify_one();
            }
        }
        if let Ok(mut state) = self.punch.mutex.lock() {
            state.shutdown = true;
            self.punch.work_ready.notify_one();
            self.punch.space_or_idle.notify_all();
        }
    }
}

struct BounceBuffer {
    ptr: *mut u8,
    len: usize,
}

// SAFETY: BounceBuffer exclusively owns an anonymous MAP_PRIVATE mmap region;
// disjoint &BounceBuffer and &mut BounceBuffer borrows obey Rust aliasing rules.
unsafe impl Send for BounceBuffer {}
unsafe impl Sync for BounceBuffer {}

#[derive(Clone, Copy)]
struct SidecarIoOpts<'a> {
    file: &'a File,
    watermark: Option<&'a File>,
    page_size: usize,
    load: bool,
    punch_holes: bool,
}

#[derive(Debug, Default)]
struct SidecarTransferTimings {
    window_mib: usize,
    peers: usize,
    batches: usize,
    io_threads: usize,
    stripe_mib: usize,
    throttled: Duration,
    mem_create: Duration,
    temp_map: Duration,
    host_reg: Duration,
    dma: Duration,
    io_wait: Duration,
    hole_punch: Duration,
}

impl SidecarTransferTimings {
    fn with_transfer_config(load: bool) -> Self {
        let (io_threads, stripe_mib) = if load {
            (sidecar_read_threads(), 0)
        } else {
            (
                sidecar_write_threads(),
                sidecar_write_stripe_bytes() / (1024 * 1024),
            )
        };
        Self {
            window_mib: sidecar_window_bytes() / (1024 * 1024),
            peers: local_peer_count(),
            io_threads,
            stripe_mib,
            ..Self::default()
        }
    }

    fn format_summary(&self, op: &str, total_bytes: usize, wall: Duration) -> String {
        let total_mib = (total_bytes as f64) / (1024.0 * 1024.0);
        format!(
            concat!(
                "cuinterpose-sidecar timings: op={} total_bytes={} ",
                "total_mib={:.1} window_mib={} peers={} batches={} ",
                "throttled_ms={} wall_ms={} mem_create_ms={} temp_map_ms={} ",
                "host_reg_ms={} dma_ms={} io_wait_ms={} hole_punch_ms={} ",
                "io_threads={} stripe_mib={}",
            ),
            op,
            total_bytes,
            total_mib,
            self.window_mib,
            self.peers,
            self.batches,
            self.throttled.as_millis(),
            wall.as_millis(),
            self.mem_create.as_millis(),
            self.temp_map.as_millis(),
            self.host_reg.as_millis(),
            self.dma.as_millis(),
            self.io_wait.as_millis(),
            self.hole_punch.as_millis(),
            self.io_threads,
            self.stripe_mib,
        )
    }

    fn log_summary(&self, op: &str, total_bytes: usize, wall: Duration) {
        eprintln!("{}", self.format_summary(op, total_bytes, wall));
    }
}

fn batch_bounds(batch: &[SidecarSlice], cap: usize) -> Result<(u64, usize)> {
    let first = batch.first().ok_or(CUDA_ERROR_INVALID_VALUE)?;
    let batch_len = batch.iter().try_fold(0usize, |sum, s| {
        sum.checked_add(s.len).ok_or(CUDA_ERROR_INVALID_VALUE)
    })?;
    if batch_len > cap {
        return Err(Error::from(CUDA_ERROR_INVALID_VALUE));
    }
    Ok((first.file_offset, batch_len))
}

impl BounceBuffer {
    fn alloc(len: usize) -> Result<Self> {
        if len == 0 {
            return Err(Error::from(CUDA_ERROR_INVALID_VALUE));
        }
        let raw = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                len,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
                -1,
                0,
            )
        };
        if raw == libc::MAP_FAILED {
            return Err(Error::from(CUDA_ERROR_OUT_OF_MEMORY));
        }
        let _ = unsafe { libc::madvise(raw, len, libc::MADV_HUGEPAGE) };
        let _ = unsafe { libc::madvise(raw, len, libc::MADV_DONTDUMP) };
        Ok(Self {
            ptr: raw.cast::<u8>(),
            len,
        })
    }

    fn as_slice(&self, len: usize) -> &[u8] {
        assert!(len <= self.len);
        unsafe { std::slice::from_raw_parts(self.ptr, len) }
    }

    fn as_mut_slice(&mut self, len: usize) -> &mut [u8] {
        assert!(len <= self.len);
        unsafe { std::slice::from_raw_parts_mut(self.ptr, len) }
    }

    fn release(self) -> Result<()> {
        if unsafe { libc::munmap(self.ptr.cast::<c_void>(), self.len) } == 0 {
            Ok(())
        } else {
            Err(Error::from(CUDA_ERROR_UNKNOWN))
        }
    }
}

fn discard_bounce_pages(ptr: *mut c_void, len: usize) {
    if len > 0 && !ptr.is_null() {
        let _ = unsafe { libc::madvise(ptr, len, libc::MADV_DONTNEED) };
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct BounceSlotRegistration {
    context: usize,
    device: i32,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct BounceGroupSpec {
    numa_target: Option<usize>,
    owner: BounceSlotRegistration,
    use_ping_pong: bool,
}

struct ContextUnregisterOps<
    GetCurFn,
    SetCurFn,
    CheckValidFn,
    PrimaryActiveFn,
    UnregPrimaryFn,
    UnregCurFn,
> {
    get_current: GetCurFn,
    set_current: SetCurFn,
    check_current_valid: CheckValidFn,
    primary_active: PrimaryActiveFn,
    unregister_in_primary: UnregPrimaryFn,
    unregister_current: UnregCurFn,
}

fn unregister_with_context_ops<
    GetCurFn,
    SetCurFn,
    CheckValidFn,
    PrimaryActiveFn,
    UnregPrimaryFn,
    UnregCurFn,
>(
    ptr: *mut c_void,
    owner: BounceSlotRegistration,
    mut ops: ContextUnregisterOps<
        GetCurFn,
        SetCurFn,
        CheckValidFn,
        PrimaryActiveFn,
        UnregPrimaryFn,
        UnregCurFn,
    >,
) where
    GetCurFn: FnMut() -> Result<*mut c_void>,
    SetCurFn: FnMut(*mut c_void) -> Result<()>,
    CheckValidFn: FnMut() -> Result<()>,
    PrimaryActiveFn: FnMut(i32) -> bool,
    UnregPrimaryFn: FnMut(i32, *mut c_void) -> Result<()>,
    UnregCurFn: FnMut(*mut c_void) -> Result<()>,
{
    if ptr.is_null() {
        return;
    }
    if owner.context != 0 {
        let Ok(prev) = (ops.get_current)() else {
            return;
        };
        let target = owner.context as *mut c_void;
        if prev != target && (ops.set_current)(target).is_err() {
            let _ = (ops.set_current)(prev);
            return;
        }
        if (ops.check_current_valid)().is_ok() {
            let _ = (ops.unregister_current)(ptr);
        }
        if prev != target {
            let _ = (ops.set_current)(prev);
        }
        return;
    }
    if !(ops.primary_active)(owner.device) {
        return;
    }
    let _ = (ops.unregister_in_primary)(owner.device, ptr);
}

fn unregister_bounce_in_context(ptr: *mut c_void, owner: BounceSlotRegistration) {
    unregister_with_context_ops(
        ptr,
        owner,
        ContextUnregisterOps {
            get_current: || {
                let mut prev = std::ptr::null_mut();
                unsafe { crate::driver::cuCtxGetCurrent(&mut prev) }?;
                Ok(prev)
            },
            set_current: |ctx| unsafe { crate::driver::cuCtxSetCurrent(ctx) },
            check_current_valid: || {
                let mut dev = 0;
                unsafe { crate::driver::cuCtxGetDevice(&mut dev) }
            },
            primary_active: |dev| {
                let mut flags = 0u32;
                let mut active = 0i32;
                unsafe { crate::driver::cuDevicePrimaryCtxGetState(dev, &mut flags, &mut active) }
                    .is_ok()
                    && active != 0
            },
            unregister_in_primary: |dev, p| {
                let guard = Context::enter(0, dev)?;
                let _ = unsafe { crate::driver::cuMemHostUnregister(p) };
                guard.leave()
            },
            unregister_current: |p| unsafe { crate::driver::cuMemHostUnregister(p) },
        },
    );
}

struct BounceRegistrationState {
    slots: [Option<BounceSlotRegistration>; 2],
    registered_numa: Option<Option<usize>>,
}

impl BounceRegistrationState {
    const fn new() -> Self {
        Self {
            slots: [None, None],
            registered_numa: None,
        }
    }

    #[cfg(test)]
    fn registered(&self) -> [bool; 2] {
        [self.slots[0].is_some(), self.slots[1].is_some()]
    }

    fn prepare_for_group<RegFn, UnregFn, DiscardFn>(
        &mut self,
        bounces: &mut [BounceBuffer; 2],
        spec: BounceGroupSpec,
        mut register_fn: RegFn,
        mut unregister_fn: UnregFn,
        mut discard_fn: DiscardFn,
    ) -> Result<()>
    where
        RegFn: FnMut(*mut c_void, usize) -> Result<()>,
        UnregFn: FnMut(*mut c_void, BounceSlotRegistration),
        DiscardFn: FnMut(*mut c_void, usize),
    {
        if self.registered_numa.is_some() && self.registered_numa != Some(spec.numa_target) {
            for (slot, bounce) in bounces.iter().enumerate() {
                if let Some(prev_owner) = self.slots[slot].take() {
                    unregister_fn(bounce.ptr.cast::<c_void>(), prev_owner);
                }
                if bounce.len > 0 && !bounce.ptr.is_null() {
                    discard_fn(bounce.ptr.cast::<c_void>(), bounce.len);
                }
            }
            self.registered_numa = None;
        }
        if self.slots[0].is_none() {
            register_fn(bounces[0].ptr.cast::<c_void>(), bounces[0].len)?;
            self.slots[0] = Some(spec.owner);
        }
        self.registered_numa = Some(spec.numa_target);
        if spec.use_ping_pong && self.slots[1].is_none() {
            register_fn(bounces[1].ptr.cast::<c_void>(), bounces[1].len)?;
            self.slots[1] = Some(spec.owner);
        }
        Ok(())
    }

    fn cleanup<UnregFn>(&mut self, bounces: &[BounceBuffer; 2], mut unregister_fn: UnregFn)
    where
        UnregFn: FnMut(*mut c_void, BounceSlotRegistration),
    {
        for (slot, bounce) in bounces.iter().enumerate() {
            if let Some(prev_owner) = self.slots[slot].take() {
                unregister_fn(bounce.ptr.cast::<c_void>(), prev_owner);
            }
        }
        self.registered_numa = None;
    }
}

struct ContiguousVmmOps<ReserveFn, MapFn, SetAccessFn, UnmapFn, FreeFn> {
    reserve_va: ReserveFn,
    map_alloc: MapFn,
    set_access: SetAccessFn,
    unmap_va: UnmapFn,
    free_va: FreeFn,
}

/// Inputs needed to copy allocation bytes. ProcessState retains virtual handles and
/// mapping relationships.
#[derive(Clone)]
pub struct AllocationContent {
    pub id: AllocationId,
    pub driver: Option<u64>,
    pub size: usize,
    pub properties: CUmemAllocationProp,
    pub shared: bool,
    pub home_device: Option<i32>,
    pub mapped_devices: Vec<i32>,
    pub context: usize,
}

impl From<&Allocation> for AllocationContent {
    fn from(allocation: &Allocation) -> Self {
        Self {
            id: allocation.reference.id,
            driver: allocation.driver,
            size: allocation.size,
            properties: allocation.properties,
            shared: allocation.shared,
            home_device: allocation.home_device,
            mapped_devices: Vec::new(),
            context: allocation.context,
        }
    }
}

fn format_gpu_uuid(bytes: &[u8; 16]) -> String {
    format!(
        "GPU-{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        bytes[0],
        bytes[1],
        bytes[2],
        bytes[3],
        bytes[4],
        bytes[5],
        bytes[6],
        bytes[7],
        bytes[8],
        bytes[9],
        bytes[10],
        bytes[11],
        bytes[12],
        bytes[13],
        bytes[14],
        bytes[15],
    )
}

fn normalize_pci_bdf(raw: &str) -> Option<String> {
    let trimmed = raw.trim_matches(|c: char| c.is_ascii_whitespace() || c == '\0');
    if trimmed.is_empty() || trimmed.contains('/') {
        return None;
    }
    let lower = trimmed.to_ascii_lowercase();
    if let Some(stripped) = lower.strip_prefix("0000")
        && stripped.find(':') == Some(4)
    {
        Some(stripped.to_string())
    } else {
        Some(lower)
    }
}

fn parse_nvidia_gpu_info_uuid_and_bdf(
    contents: &str,
    fallback_dir_name: &str,
) -> Option<(String, String)> {
    let mut uuid: Option<&str> = None;
    let mut bus_loc: Option<&str> = None;
    for line in contents.lines() {
        let Some((key, value)) = line.split_once(':') else {
            continue;
        };
        let key = key.trim();
        let value = value.trim();
        if key.eq_ignore_ascii_case("GPU UUID") && !value.is_empty() {
            uuid = Some(value);
        } else if key.eq_ignore_ascii_case("Bus Location") && !value.is_empty() {
            bus_loc = Some(value);
        }
    }
    let uuid = uuid?.to_string();
    let bdf = bus_loc
        .and_then(normalize_pci_bdf)
        .or_else(|| normalize_pci_bdf(fallback_dir_name))?;
    Some((uuid, bdf))
}

fn lookup_live_gpu_numa_from_roots(
    target_uuid: &str,
    nvidia_gpus_dir: &std::path::Path,
    sys_pci_devices_dir: &std::path::Path,
) -> Option<i32> {
    let entries = std::fs::read_dir(nvidia_gpus_dir).ok()?;
    for entry in entries.flatten() {
        let dir_name = entry.file_name();
        let dir_name_str = dir_name.to_string_lossy();
        let info_path = entry.path().join("information");
        let Ok(contents) = std::fs::read_to_string(&info_path) else {
            continue;
        };
        let Some((found_uuid, bdf)) = parse_nvidia_gpu_info_uuid_and_bdf(&contents, &dir_name_str)
        else {
            continue;
        };
        if !found_uuid.eq_ignore_ascii_case(target_uuid) {
            continue;
        };
        let numa_path = sys_pci_devices_dir.join(&bdf).join("numa_node");
        let raw_numa = std::fs::read_to_string(&numa_path).ok()?;
        let parsed = raw_numa.trim().parse::<i32>().ok()?;
        return Some(parsed.max(0));
    }
    None
}

fn online_host_numa_nodes_from_dir(node_dir: &std::path::Path) -> Vec<i32> {
    let Ok(entries) = std::fs::read_dir(node_dir) else {
        return Vec::new();
    };
    let mut nodes: Vec<i32> = entries
        .flatten()
        .filter_map(|entry| {
            let name = entry.file_name();
            let s = name.to_str()?;
            let id = s.strip_prefix("node")?.parse::<i32>().ok()?;
            (0..1024).contains(&id).then_some(id)
        })
        .collect();
    nodes.sort_unstable();
    nodes.dedup();
    nodes
}

pub(crate) fn online_host_numa_nodes() -> Vec<i32> {
    online_host_numa_nodes_from_dir(std::path::Path::new("/sys/devices/system/node"))
}

pub(crate) fn query_device_host_numa_id(device: i32) -> Option<i32> {
    let mut raw_uuid = [0u8; 16];
    if unsafe { crate::driver::cuDeviceGetUuid_v2(&mut raw_uuid, device) }.is_ok() {
        let target_uuid = format_gpu_uuid(&raw_uuid);
        if let Some(numa_id) = lookup_live_gpu_numa_from_roots(
            &target_uuid,
            std::path::Path::new("/proc/driver/nvidia/gpus"),
            std::path::Path::new("/sys/bus/pci/devices"),
        ) {
            return Some(numa_id);
        }
    }
    let mut value = -1;
    unsafe {
        crate::driver::cuDeviceGetAttribute(
            &mut value,
            CUdevice_attribute::CU_DEVICE_ATTRIBUTE_HOST_NUMA_ID,
            device,
        )
    }
    .ok()
    .map(|()| value.max(0))
}

fn candidate_host_numa_nodes(
    saved_id: i32,
    preferred_dev_numa: Option<i32>,
    mapped_dev_numas: &[i32],
    visible_dev_numas: &[i32],
    online_host_numas: &[i32],
) -> Vec<i32> {
    let mut out = Vec::with_capacity(
        4 + mapped_dev_numas.len() + visible_dev_numas.len() + online_host_numas.len(),
    );
    let mut push_unique = |node: i32| {
        let clamped = node.max(0);
        if !out.contains(&clamped) {
            out.push(clamped);
        }
    };
    if let Some(node) = preferred_dev_numa {
        push_unique(node);
    }
    if saved_id >= 0 {
        push_unique(saved_id);
    }
    for &node in mapped_dev_numas {
        push_unique(node);
    }
    for &node in visible_dev_numas {
        push_unique(node);
    }
    for &node in online_host_numas {
        push_unique(node);
    }
    push_unique(0);
    out
}

fn is_recoverable_host_numa_error(err: &Error) -> bool {
    matches!(
        err,
        Error::Cuda(
            CUDA_ERROR_INVALID_VALUE | CUDA_ERROR_INVALID_DEVICE | CUDA_ERROR_NOT_SUPPORTED
        )
    )
}

fn probe_host_numa_candidate(
    allocation: &AllocationContent,
    cand_props: &CUmemAllocationProp,
) -> Result<u64> {
    let mut driver = 0;
    unsafe { crate::driver::cuMemCreate(&mut driver, allocation.size, cand_props, 0) }?;
    let mut probe_va = 0u64;
    let mut mapped = false;
    let probe_res = (|| -> Result<()> {
        unsafe { crate::driver::cuMemAddressReserve(&mut probe_va, allocation.size, 0, 0, 0) }?;
        let map_and_access = (|| -> Result<()> {
            unsafe { crate::driver::cuMemMap(probe_va, allocation.size, 0, driver, 0) }?;
            mapped = true;
            let mut probe_access = Vec::with_capacity(1 + allocation.mapped_devices.len());
            probe_access.push(CUmemAccessDesc {
                location: cand_props.location,
                flags: CUmemAccess_flags::CU_MEM_ACCESS_FLAGS_PROT_READWRITE,
            });
            for &dev in &allocation.mapped_devices {
                probe_access.push(CUmemAccessDesc {
                    location: CUmemLocation {
                        type_: CUmemLocationType::CU_MEM_LOCATION_TYPE_DEVICE,
                        id: dev,
                    },
                    flags: CUmemAccess_flags::CU_MEM_ACCESS_FLAGS_PROT_READWRITE,
                });
            }
            unsafe {
                crate::driver::cuMemSetAccess(
                    probe_va,
                    allocation.size,
                    probe_access.as_ptr(),
                    probe_access.len(),
                )
            }
        })();
        let mut cleanup = map_and_access;
        if mapped {
            cleanup = cleanup.and(unsafe { crate::driver::cuMemUnmap(probe_va, allocation.size) });
        }
        cleanup.and(unsafe { crate::driver::cuMemAddressFree(probe_va, allocation.size) })
    })();
    if let Err(err) = probe_res {
        crate::runtime::must_complete(unsafe { crate::driver::cuMemRelease(driver) });
        return Err(err);
    }
    Ok(driver)
}

fn create_restored_allocation(allocation: &mut AllocationContent) -> Result<()> {
    let mut properties = allocation.properties;
    if allocation.shared {
        properties.requestedHandleTypes =
            CUmemAllocationHandleType::CU_MEM_HANDLE_TYPE_POSIX_FILE_DESCRIPTOR;
    }
    if properties.location.type_ != CUmemLocationType::CU_MEM_LOCATION_TYPE_HOST_NUMA {
        let mut driver = 0;
        unsafe { crate::driver::cuMemCreate(&mut driver, allocation.size, &properties, 0) }
            .inspect_err(|err| {
                eprintln!(
                    "cuinterpose: cuMemCreate failed (size={}, shared={}, loc={:?}:{}): {err}",
                    allocation.size,
                    allocation.shared,
                    properties.location.type_,
                    properties.location.id,
                );
            })?;
        allocation.driver = Some(driver);
        return Ok(());
    }

    let saved_id = properties.location.id;
    let probe_device = allocation
        .home_device
        .or_else(|| allocation.mapped_devices.first().copied())
        .unwrap_or(0);
    let preferred_dev_numa = query_device_host_numa_id(probe_device);
    let mapped_dev_numas: Vec<i32> = allocation
        .mapped_devices
        .iter()
        .filter_map(|&dev| query_device_host_numa_id(dev))
        .collect();
    let visible_dev_numas: Vec<i32> = (0..16).map_while(query_device_host_numa_id).collect();
    let online_host_numas = online_host_numa_nodes();
    let candidates = candidate_host_numa_nodes(
        saved_id,
        preferred_dev_numa,
        &mapped_dev_numas,
        &visible_dev_numas,
        &online_host_numas,
    );

    Context::run(allocation.context, probe_device, || {
        let mut last_err: Option<Error> = None;
        for &cand_id in &candidates {
            let mut cand_props = properties;
            cand_props.location.id = cand_id;
            match probe_host_numa_candidate(allocation, &cand_props) {
                Ok(driver) => {
                    if cand_id != saved_id {
                        eprintln!(
                            "cuinterpose: remapped HOST_NUMA allocation (size={}, shared={}) from node {} to node {}",
                            allocation.size, allocation.shared, saved_id, cand_id,
                        );
                    }
                    allocation.driver = Some(driver);
                    allocation.properties.location.id = cand_id;
                    return Ok(());
                }
                Err(err) if is_recoverable_host_numa_error(&err) => {
                    last_err = Some(err);
                }
                Err(err) => {
                    eprintln!(
                        "cuinterpose: HOST_NUMA cuMemCreate/probe failed (size={}, shared={}, cand_node={cand_id}, saved_node={saved_id}): {err}",
                        allocation.size, allocation.shared,
                    );
                    return Err(err);
                }
            }
        }
        let err = last_err.unwrap_or(Error::Cuda(CUDA_ERROR_INVALID_VALUE));
        eprintln!(
            "cuinterpose: HOST_NUMA restore exhausted candidate nodes {candidates:?} (size={}, shared={}, saved_node={saved_id}): {err}",
            allocation.size, allocation.shared,
        );
        Err(err)
    })
}

pub struct Arena {
    pub(crate) size: usize,
    offsets: BTreeMap<AllocationId, usize>,
}

impl Arena {
    /// Stream carrier-backed GPU allocations through a reusable MADV_DONTDUMP bounce
    /// buffer directly into an unmounted host sidecar file received over SCM_RIGHTS so
    /// CRIU never dumps or restores hundreds of gigabytes of GPU carrier pages.
    pub fn save_sidecar(
        allocations: &[AllocationContent],
        sidecar_file: File,
        watermark_file: Option<File>,
    ) -> Result<Option<Self>> {
        if allocations.is_empty() {
            drop(sidecar_file);
            drop(watermark_file);
            return Ok(None);
        }
        let sidecar_meta = sidecar_file
            .metadata()
            .map_err(|err| Error::io("stat sidecar carrier", err))?;
        if !sidecar_meta.file_type().is_file()
            || sidecar_meta.len() > cuinterpose_protocol::MAX_CARRIER_BYTES
        {
            return Err(Error::from(CUDA_ERROR_INVALID_VALUE));
        }
        if let Some(wm) = &watermark_file {
            let wm_meta = wm
                .metadata()
                .map_err(|err| Error::io("stat sidecar watermark", err))?;
            if !wm_meta.file_type().is_file()
                || wm_meta.len() > cuinterpose_protocol::MAX_WATERMARK_BYTES
            {
                return Err(Error::from(CUDA_ERROR_INVALID_VALUE));
            }
        }
        let wall_start = Instant::now();
        let mut timings = SidecarTransferTimings::with_transfer_config(false);
        let device_numa =
            resolve_device_numa_map(allocations, super::numa::numa_node_for_device_opt);
        let order = ordered_sidecar_indices_with_numa(allocations, &device_numa);
        let mut offsets = BTreeMap::new();
        let mut size = 0usize;
        for &idx in &order {
            let allocation = &allocations[idx];
            if allocation.driver.is_none()
                || allocation.size == 0
                || offsets.insert(allocation.id, size).is_some()
            {
                return Err(Error::from(CUDA_ERROR_INVALID_VALUE));
            }
            size = size
                .checked_add(allocation.size)
                .ok_or(CUDA_ERROR_OUT_OF_MEMORY)?;
        }
        if (size as u64) > cuinterpose_protocol::MAX_CARRIER_BYTES {
            return Err(Error::from(CUDA_ERROR_OUT_OF_MEMORY));
        }
        let arena = Self { size, offsets };
        arena.verify_contiguous_write_order_with_numa(allocations, &order, &device_numa)?;
        let io_opts = SidecarIoOpts {
            file: &sidecar_file,
            watermark: watermark_file.as_ref(),
            page_size: os_page_size(),
            load: false,
            punch_holes: false,
        };
        arena.copy_sidecar(allocations, &order, &device_numa, io_opts, &mut timings)?;
        drop(watermark_file);
        drop(sidecar_file);
        timings.log_summary("save", arena.size, wall_start.elapsed());
        Ok(Some(arena))
    }

    /// Verify that the two-stage sidecar write order (HOST_NUMA allocations followed by
    /// BTreeMap<(numa_node, context, location.id)> device groups) writes strictly
    /// contiguously from byte offset 0 to self.size with no gaps or out-of-order jumps.
    /// The Go sidecar streamer relies on monotonic file growth while streaming 64 MiB
    /// chunks to GCS.
    fn verify_contiguous_write_order_with_numa(
        &self,
        allocations: &[AllocationContent],
        order: &[usize],
        device_numa: &BTreeMap<i32, Option<usize>>,
    ) -> Result<()> {
        let mut cursor = 0usize;
        let mut groups: BTreeMap<DeviceGroupKey, Vec<&AllocationContent>> = BTreeMap::new();
        for &idx in order {
            let allocation = &allocations[idx];
            if allocation.properties.location.type_
                == CUmemLocationType::CU_MEM_LOCATION_TYPE_HOST_NUMA
            {
                if self.offsets.get(&allocation.id) != Some(&cursor) {
                    return Err(Error::from(CUDA_ERROR_INVALID_VALUE));
                }
                cursor = cursor
                    .checked_add(allocation.size)
                    .ok_or(CUDA_ERROR_OUT_OF_MEMORY)?;
                continue;
            }
            groups
                .entry(device_group_key(allocation, device_numa))
                .or_default()
                .push(allocation);
        }
        for group in groups.values() {
            for allocation in group {
                if self.offsets.get(&allocation.id) != Some(&cursor) {
                    return Err(Error::from(CUDA_ERROR_INVALID_VALUE));
                }
                cursor = cursor
                    .checked_add(allocation.size)
                    .ok_or(CUDA_ERROR_OUT_OF_MEMORY)?;
            }
        }
        if cursor != self.size {
            return Err(Error::from(CUDA_ERROR_INVALID_VALUE));
        }
        Ok(())
    }

    #[cfg(test)]
    fn verify_contiguous_write_order(
        &self,
        allocations: &[AllocationContent],
        order: &[usize],
    ) -> Result<()> {
        let device_numa =
            resolve_device_numa_map(allocations, super::numa::numa_node_for_device_opt);
        self.verify_contiguous_write_order_with_numa(allocations, order, &device_numa)
    }

    fn ordered_load_indices(&self, allocations: &[AllocationContent]) -> Result<Vec<usize>> {
        if allocations.len() != self.offsets.len() {
            return Err(Error::from(CUDA_ERROR_INVALID_VALUE));
        }
        let mut indexed: Vec<(usize, usize)> = Vec::with_capacity(allocations.len());
        for (idx, allocation) in allocations.iter().enumerate() {
            let &offset = self
                .offsets
                .get(&allocation.id)
                .ok_or(CUDA_ERROR_INVALID_VALUE)?;
            indexed.push((offset, idx));
        }
        indexed.sort_by_key(|&(offset, idx)| (offset, allocations[idx].id));
        let order: Vec<usize> = indexed.into_iter().map(|(_, idx)| idx).collect();
        let mut cursor = 0usize;
        for &idx in &order {
            let allocation = &allocations[idx];
            if allocation.driver.is_some()
                || allocation.size == 0
                || self.offsets.get(&allocation.id) != Some(&cursor)
            {
                return Err(Error::from(CUDA_ERROR_INVALID_VALUE));
            }
            cursor = cursor
                .checked_add(allocation.size)
                .ok_or(CUDA_ERROR_INVALID_VALUE)?;
        }
        if cursor != self.size {
            return Err(Error::from(CUDA_ERROR_INVALID_VALUE));
        }
        Ok(order)
    }

    /// Recreate shared or carrier-backed GPU allocations by streaming HtoD from an
    /// external sidecar file received over SCM_RIGHTS, punching tmpfs holes as batches
    /// complete when punch_holes is true.
    pub fn load_sidecar(
        &self,
        allocations: &mut [AllocationContent],
        sidecar_file: File,
        punch_holes: bool,
    ) -> Result<()> {
        if allocations.is_empty() {
            if self.size != 0 {
                return Err(Error::from(CUDA_ERROR_INVALID_VALUE));
            }
            drop(sidecar_file);
            return Ok(());
        }
        let wall_start = Instant::now();
        let mut timings = SidecarTransferTimings::with_transfer_config(true);
        let order = self.ordered_load_indices(allocations)?;
        let mut fresh = allocations.to_vec();
        let file_meta = sidecar_file
            .metadata()
            .map_err(|err| Error::io("stat sidecar carrier", err))?;
        if !file_meta.file_type().is_file()
            || file_meta.len() > cuinterpose_protocol::MAX_CARRIER_BYTES
            || file_meta.len() != self.size as u64
        {
            return Err(Error::from(CUDA_ERROR_INVALID_VALUE));
        }
        let mem_create_start = Instant::now();
        for allocation in &mut fresh {
            create_restored_allocation(allocation)?;
        }
        timings.mem_create += mem_create_start.elapsed();
        let device_numa = resolve_device_numa_map(&fresh, super::numa::numa_node_for_device_opt);
        let io_opts = SidecarIoOpts {
            file: &sidecar_file,
            watermark: None,
            page_size: os_page_size(),
            load: true,
            punch_holes,
        };
        self.copy_sidecar(&fresh, &order, &device_numa, io_opts, &mut timings)?;
        drop(sidecar_file);
        for (allocation, fresh) in allocations.iter_mut().zip(fresh) {
            allocation.driver = fresh.driver;
            allocation.properties.location = fresh.properties.location;
        }
        timings.log_summary("load", self.size, wall_start.elapsed());
        Ok(())
    }

    fn copy_sidecar(
        &self,
        allocations: &[AllocationContent],
        order: &[usize],
        device_numa: &BTreeMap<i32, Option<usize>>,
        io: SidecarIoOpts<'_>,
        timings: &mut SidecarTransferTimings,
    ) -> Result<()> {
        let first_idx = *order.first().ok_or(CUDA_ERROR_INVALID_VALUE)?;
        let first = &allocations[first_idx];
        let fallback_dev =
            if first.properties.location.type_ == CUmemLocationType::CU_MEM_LOCATION_TYPE_DEVICE {
                first.properties.location.id
            } else {
                first
                    .home_device
                    .or_else(|| first.mapped_devices.first().copied())
                    .unwrap_or_else(|| context_device(&first.properties))
            };
        Context::run(first.context, fallback_dev, || {
            self.copy_sidecar_groups(allocations, order, device_numa, io, timings)
        })
    }

    fn dma_sidecar_batch(
        batch: &[SidecarSlice],
        bounce: &mut BounceBuffer,
        streams: &[*mut c_void],
        load: bool,
    ) -> Result<()> {
        if batch.is_empty() {
            return Ok(());
        }
        let (batch_file_off, _) = batch_bounds(batch, bounce.len)?;
        let mut enqueued = false;
        let mut synced = false;
        let dma_result = (|| -> Result<()> {
            for (idx, slice) in batch.iter().enumerate() {
                let rel_off = usize::try_from(
                    slice
                        .file_offset
                        .checked_sub(batch_file_off)
                        .ok_or(CUDA_ERROR_INVALID_VALUE)?,
                )
                .map_err(|_| CUDA_ERROR_INVALID_VALUE)?;
                let host = unsafe { bounce.ptr.add(rel_off).cast::<c_void>() };
                let raw_stream = streams[idx % streams.len()];
                enqueued = true;
                if load {
                    unsafe {
                        crate::driver::cuMemcpyHtoDAsync_v2(
                            slice.dev_addr,
                            host,
                            slice.len,
                            raw_stream,
                        )
                    }?;
                } else {
                    unsafe {
                        crate::driver::cuMemcpyDtoHAsync_v2(
                            host,
                            slice.dev_addr,
                            slice.len,
                            raw_stream,
                        )
                    }?;
                }
            }
            for &raw_stream in streams {
                unsafe { crate::driver::cuStreamSynchronize(raw_stream) }?;
            }
            synced = true;
            Ok(())
        })();
        if enqueued && !synced {
            for &raw_stream in streams {
                if unsafe { crate::driver::cuStreamSynchronize(raw_stream) }.is_err() {
                    let message =
                        b"cuinterpose: CUDA sidecar copy completion unknown; terminating without cleanup\n";
                    unsafe {
                        libc::write(libc::STDERR_FILENO, message.as_ptr().cast(), message.len());
                        libc::_exit(127);
                    }
                }
            }
        }
        dma_result
    }

    fn transfer_sidecar_batch(
        batch: &[SidecarSlice],
        bounce: &mut BounceBuffer,
        streams: &[*mut c_void],
        io: SidecarIoOpts<'_>,
        worker: Option<&SidecarIoWorker>,
        numa: Option<NumaTarget>,
        timings: &mut SidecarTransferTimings,
    ) -> Result<()> {
        if batch.is_empty() {
            return Ok(());
        }
        let (batch_file_off, batch_len) = batch_bounds(batch, bounce.len)?;
        if io.load {
            let io_start = Instant::now();
            if let Some(worker) = worker {
                worker.read_parallel(
                    io.file.as_raw_fd(),
                    bounce.ptr as usize,
                    batch_len,
                    batch_file_off,
                    io.page_size,
                    numa,
                )?;
            } else {
                read_exact_at_chunked(io.file, bounce.as_mut_slice(batch_len), batch_file_off)?;
            }
            timings.io_wait += io_start.elapsed();
        }
        let dma_start = Instant::now();
        Self::dma_sidecar_batch(batch, bounce, streams, io.load)?;
        timings.dma += dma_start.elapsed();
        if io.load {
            if io.punch_holes {
                let punch_start = Instant::now();
                punch_file_hole(io.file, batch_file_off, batch_len as u64, io.page_size);
                timings.hole_punch += punch_start.elapsed();
            }
        } else {
            let io_start = Instant::now();
            let step_throttled = if let Some(worker) = worker {
                worker.write_parallel(io, bounce.ptr as usize, batch_len, batch_file_off, numa)?
            } else {
                write_all_at_chunked(
                    io.file,
                    io.watermark,
                    bounce.as_slice(batch_len),
                    batch_file_off,
                )?
            };
            timings.io_wait += io_start.elapsed();
            timings.throttled += step_throttled;
        }
        Ok(())
    }

    /// Overlap PCIe DMA on the main CUDA thread with parallel carrier file `pwrite64` /
    /// `pread64` (`cuinterpose-io0..N-1` coordinated by `cuinterpose-sav`) and decoupled
    /// background hole punching (`cuinterpose-pnc`) across two ping-pong bounce buffers
    /// without calling `pthread_create` or `malloc` during checkpoint or restore.
    /// On snapshot (`!io.load`), contiguous stripes commit `watermark_fd` strictly after
    /// all workers in each stripe complete so Go live sidecar streaming never reads an
    /// unwritten hole.
    fn run_ping_pong_batches<F>(
        batches: &[&[SidecarSlice]],
        bounces: &mut [BounceBuffer; 2],
        io: SidecarIoOpts<'_>,
        worker: &SidecarIoWorker,
        numa: Option<NumaTarget>,
        timings: &mut SidecarTransferTimings,
        mut run_dma: F,
    ) -> Result<()>
    where
        F: FnMut(&[SidecarSlice], &mut BounceBuffer) -> Result<()>,
    {
        if batches.is_empty() {
            return Ok(());
        }
        let file_fd = io.file.as_raw_fd();
        let watermark_fd = io.watermark.map(AsRawFd::as_raw_fd);
        if !io.load {
            let (mut prev_off, mut prev_len) = batch_bounds(batches[0], bounces[0].len)?;
            let dma_start = Instant::now();
            run_dma(batches[0], &mut bounces[0])?;
            timings.dma += dma_start.elapsed();
            let mut prev_idx = 0usize;

            for &batch in &batches[1..] {
                let cur_idx = 1 - prev_idx;
                let (cur_off, cur_len) = batch_bounds(batch, bounces[cur_idx].len)?;
                let (first, second) = bounces.split_at_mut(1);
                let (prev_buf, cur_buf): (&BounceBuffer, &mut BounceBuffer) = if prev_idx == 0 {
                    (&first[0], &mut second[0])
                } else {
                    (&second[0], &mut first[0])
                };
                assert!(prev_len <= prev_buf.len);
                let (step_dma, step_io_wait, step_throttled) = worker.run_save_concurrent(
                    SidecarSaveBatchTask {
                        fd: file_fd,
                        watermark_fd,
                        buf_ptr: prev_buf.ptr as usize,
                        len: prev_len,
                        file_offset: prev_off,
                        page_size: io.page_size,
                        write_threads: worker.write_threads,
                        stripe_bytes: worker.write_stripe_bytes,
                        allow_tmpfs_mmap: worker.allow_tmpfs_mmap,
                        numa,
                    },
                    || run_dma(batch, cur_buf),
                )?;
                timings.dma += step_dma;
                timings.io_wait += step_io_wait;
                timings.throttled += step_throttled;
                prev_idx = cur_idx;
                prev_off = cur_off;
                prev_len = cur_len;
            }
            let tail_start = Instant::now();
            let tail_ptr = bounces[prev_idx].ptr as usize;
            let tail_throttled = worker.write_parallel(io, tail_ptr, prev_len, prev_off, numa)?;
            timings.io_wait += tail_start.elapsed();
            timings.throttled += tail_throttled;
            return Ok(());
        }

        // Restore (io.load == true): pre-read batch[0] across parallel reader workers,
        // then overlap HtoD of batch[i] with parallel pre-reading of batch[i+1] into the
        // alternate bounce buffer. Hole punching for batch[i] is enqueued onto the
        // dedicated `cuinterpose-pnc` worker ONLY AFTER batch[i] was read into bounce
        // memory AND its HtoD `run_dma` (`cuStreamSynchronize`) completed.
        let load_res = (|| -> Result<()> {
            let (mut cur_off, mut cur_len) = batch_bounds(batches[0], bounces[0].len)?;
            let preread_start = Instant::now();
            worker.read_parallel(
                file_fd,
                bounces[0].ptr as usize,
                cur_len,
                cur_off,
                io.page_size,
                numa,
            )?;
            timings.io_wait += preread_start.elapsed();
            let mut cur_idx = 0usize;

            for (idx, &batch) in batches.iter().enumerate() {
                let next_batch = batches.get(idx + 1).copied();
                if next_batch.is_none() {
                    let dma_start = Instant::now();
                    run_dma(batch, &mut bounces[cur_idx])?;
                    timings.dma += dma_start.elapsed();
                    if io.punch_holes {
                        worker.enqueue_punch(file_fd, cur_off, cur_len as u64, io.page_size, numa);
                    }
                    break;
                }

                let next_idx = 1 - cur_idx;
                let next_bounds = next_batch
                    .map(|nb| batch_bounds(nb, bounces[next_idx].len))
                    .transpose()?;
                let (first, second) = bounces.split_at_mut(1);
                let (cur_buf, next_buf): (&mut BounceBuffer, &mut BounceBuffer) = if cur_idx == 0 {
                    (&mut first[0], &mut second[0])
                } else {
                    (&mut second[0], &mut first[0])
                };
                let read_next = next_bounds.map(|(n_off, n_len)| {
                    assert!(n_len <= next_buf.len);
                    (next_buf.ptr as usize, n_len, n_off)
                });
                let (step_dma, step_io_wait) =
                    worker.run_load_concurrent(file_fd, io.page_size, read_next, numa, || {
                        run_dma(batch, cur_buf)
                    })?;
                timings.dma += step_dma;
                timings.io_wait += step_io_wait;

                if io.punch_holes {
                    worker.enqueue_punch(file_fd, cur_off, cur_len as u64, io.page_size, numa);
                }
                if let Some((n_off, n_len)) = next_bounds {
                    cur_idx = next_idx;
                    cur_off = n_off;
                    cur_len = n_len;
                }
            }
            Ok(())
        })();

        // Always drain queued hole punches before returning while `io.file` remains open.
        timings.hole_punch += worker.flush_punches();
        load_res
    }

    /// Reserve one contiguous temporary VA range `[base, base + total)`, map every
    /// allocation in `group` back-to-back, issue a single `cuMemSetAccess` across
    /// `[base, base + mapped_bytes)`, invoke `body(base, timings)`, and tear down with a
    /// single `cuMemUnmap(base, mapped_bytes)` (covering partial-map error cleanup cleanly)
    /// before `cuMemAddressFree(base, total)`.
    fn map_contiguous_group_and_run<ReserveFn, MapFn, SetAccessFn, UnmapFn, FreeFn, BodyFn>(
        group: &[&AllocationContent],
        total: usize,
        timings: &mut SidecarTransferTimings,
        mut ops: ContiguousVmmOps<ReserveFn, MapFn, SetAccessFn, UnmapFn, FreeFn>,
        body: BodyFn,
    ) -> Result<()>
    where
        ReserveFn: FnMut(usize) -> Result<u64>,
        MapFn: FnMut(u64, usize, u64) -> Result<()>,
        SetAccessFn: FnMut(u64, usize) -> Result<()>,
        UnmapFn: FnMut(u64, usize) -> Result<()>,
        FreeFn: FnMut(u64, usize) -> Result<()>,
        BodyFn: FnOnce(u64, &mut SidecarTransferTimings) -> Result<()>,
    {
        let map_start = Instant::now();
        let base = (ops.reserve_va)(total)?;
        let mut mapped_bytes = 0usize;
        let run_result = (|| -> Result<()> {
            for allocation in group {
                let address = base
                    .checked_add(mapped_bytes as u64)
                    .ok_or(CUDA_ERROR_INVALID_VALUE)?;
                let handle = allocation.driver.ok_or(CUDA_ERROR_INVALID_HANDLE)?;
                (ops.map_alloc)(address, allocation.size, handle)?;
                mapped_bytes = mapped_bytes
                    .checked_add(allocation.size)
                    .ok_or(CUDA_ERROR_OUT_OF_MEMORY)?;
            }
            if mapped_bytes > 0 {
                (ops.set_access)(base, mapped_bytes)?;
            }
            timings.temp_map += map_start.elapsed();
            body(base, timings)
        })();
        let unmap_start = Instant::now();
        let mut final_result = run_result;
        if mapped_bytes > 0 {
            final_result = final_result.and((ops.unmap_va)(base, mapped_bytes));
        }
        final_result = final_result.and((ops.free_va)(base, total));
        timings.temp_map += unmap_start.elapsed();
        final_result
    }

    fn copy_sidecar_groups(
        &self,
        allocations: &[AllocationContent],
        order: &[usize],
        device_numa: &BTreeMap<i32, Option<usize>>,
        io: SidecarIoOpts<'_>,
        timings: &mut SidecarTransferTimings,
    ) -> Result<()> {
        let window_limit = sidecar_window_bytes();
        timings.window_mib = window_limit / (1024 * 1024);
        timings.peers = local_peer_count();
        let stream_target = dma_stream_count();
        let double_buffer = sidecar_double_buffer_enabled();
        let mut groups: BTreeMap<DeviceGroupKey, Vec<&AllocationContent>> = BTreeMap::new();
        for &idx in order {
            let allocation = &allocations[idx];
            if allocation.properties.location.type_
                == CUmemLocationType::CU_MEM_LOCATION_TYPE_HOST_NUMA
            {
                self.copy_sidecar_host(allocation, io, timings)?;
                continue;
            }
            groups
                .entry(device_group_key(allocation, device_numa))
                .or_default()
                .push(allocation);
        }
        if groups.is_empty() {
            return Ok(());
        }
        let mut max_group_bytes = 0usize;
        for group in groups.values() {
            let group_bytes = group.iter().try_fold(0usize, |sum, a| {
                sum.checked_add(a.size).ok_or(CUDA_ERROR_OUT_OF_MEMORY)
            })?;
            max_group_bytes = max_group_bytes.max(group_bytes);
        }
        let (bounce_len, second_len) =
            plan_sidecar_bounce_buffers(window_limit, max_group_bytes, io.page_size, double_buffer);
        let bounce_alloc_start = Instant::now();
        let bounce_a = BounceBuffer::alloc(bounce_len)?;
        let bounce_b = match BounceBuffer::alloc(second_len) {
            Ok(buf) => buf,
            Err(err) => {
                crate::runtime::must_complete(bounce_a.release());
                return Err(err);
            }
        };
        timings.host_reg += bounce_alloc_start.elapsed();
        let mut bounces = [bounce_a, bounce_b];
        let mut reg_state = BounceRegistrationState::new();
        let slice_max = (bounce_len / stream_target)
            .clamp(MIN_DMA_SLICE_BYTES, MAX_DMA_SLICE_BYTES)
            .min(bounce_len);

        let all_groups_result = (|| -> Result<()> {
            for ((_numa_key, context, device), group) in groups {
                let total = group.iter().try_fold(0usize, |sum, a| {
                    sum.checked_add(a.size).ok_or(CUDA_ERROR_OUT_OF_MEMORY)
                })?;
                let mut segments = Vec::new();
                segments
                    .try_reserve_exact(group.len())
                    .map_err(|_| CUDA_ERROR_OUT_OF_MEMORY)?;
                let ctx_guard = Context::enter(context, device)?;
                let mut transfer_device = 0;
                let group_result = match unsafe {
                    crate::driver::cuCtxGetDevice(&mut transfer_device)
                } {
                    Ok(()) => {
                        // Bind CPU affinity and best-effort MPOL_PREFERRED to the GPU's
                        // local NUMA node BEFORE `cuMemHostRegister_v2` faults the
                        // bounce buffers and BEFORE sidecar I/O workers execute.
                        let (_numa_guard, numa_target) =
                            super::numa::bind_for_cuda_device(transfer_device);
                        let target_numa = numa_target.map(|t| t.numa_node);
                        let group_owner = BounceSlotRegistration {
                            context,
                            device: transfer_device,
                        };
                        let access = CUmemAccessDesc {
                            location: cudarc::driver::sys::CUmemLocation {
                                type_: CUmemLocationType::CU_MEM_LOCATION_TYPE_DEVICE,
                                id: transfer_device,
                            },
                            flags: CUmemAccess_flags::CU_MEM_ACCESS_FLAGS_PROT_READWRITE,
                        };
                        Self::map_contiguous_group_and_run(
                            &group,
                            total,
                            timings,
                            ContiguousVmmOps {
                                reserve_va: |size| {
                                    let mut base = 0u64;
                                    unsafe {
                                        crate::driver::cuMemAddressReserve(&mut base, size, 0, 0, 0)
                                    }?;
                                    Ok(base)
                                },
                                map_alloc: |address, size, handle| unsafe {
                                    crate::driver::cuMemMap(address, size, 0, handle, 0)
                                },
                                set_access: |base, size| unsafe {
                                    crate::driver::cuMemSetAccess(base, size, &access, 1)
                                },
                                unmap_va: |base, size| unsafe {
                                    crate::driver::cuMemUnmap(base, size)
                                },
                                free_va: |base, size| unsafe {
                                    crate::driver::cuMemAddressFree(base, size)
                                },
                            },
                            |base, timings| {
                                let mut streams = [std::ptr::null_mut::<c_void>(); MAX_DMA_STREAMS];
                                let mut stream_count = 0usize;
                                let dma_body = (|| -> Result<()> {
                                    let mut rel_offset = 0usize;
                                    for allocation in &group {
                                        let address = base
                                            .checked_add(rel_offset as u64)
                                            .ok_or(CUDA_ERROR_INVALID_VALUE)?;
                                        let file_offset = *self
                                            .offsets
                                            .get(&allocation.id)
                                            .ok_or(CUDA_ERROR_INVALID_HANDLE)?
                                            as u64;
                                        segments.push((address, file_offset, allocation.size));
                                        rel_offset += allocation.size;
                                    }
                                    let slices = split_sidecar_slices(&segments, slice_max)?;
                                    let batches = batch_sidecar_slices(&slices, bounces[0].len);
                                    timings.batches += batches.len();
                                    let use_ping_pong = double_buffer
                                        && batches.len() > 1
                                        && bounces[1].len >= bounces[0].len;

                                    let reg_start = Instant::now();
                                    reg_state.prepare_for_group(
                                        &mut bounces,
                                        BounceGroupSpec {
                                            numa_target: target_numa,
                                            owner: group_owner,
                                            use_ping_pong,
                                        },
                                        |ptr, len| unsafe {
                                            crate::driver::cuMemHostRegister_v2(
                                                ptr,
                                                len,
                                                CU_MEMHOSTREGISTER_PORTABLE,
                                            )
                                        },
                                        unregister_bounce_in_context,
                                        discard_bounce_pages,
                                    )?;
                                    timings.host_reg += reg_start.elapsed();

                                    let num_streams =
                                        stream_target.min(slices.len().max(1)).min(MAX_DMA_STREAMS);
                                    for slot in streams.iter_mut().take(num_streams) {
                                        let mut raw_stream = std::ptr::null_mut::<c_void>();
                                        unsafe {
                                            crate::driver::cuStreamCreate(
                                                &mut raw_stream,
                                                CUstream_flags::CU_STREAM_NON_BLOCKING,
                                            )
                                        }?;
                                        *slot = raw_stream;
                                        stream_count += 1;
                                    }
                                    let active_streams = &streams[..stream_count];
                                    if use_ping_pong {
                                        let worker = crate::runtime::sidecar_io()?;
                                        Self::run_ping_pong_batches(
                                            &batches,
                                            &mut bounces,
                                            io,
                                            worker,
                                            numa_target,
                                            timings,
                                            |batch, buf| {
                                                Self::dma_sidecar_batch(
                                                    batch,
                                                    buf,
                                                    active_streams,
                                                    io.load,
                                                )
                                            },
                                        )?;
                                    } else {
                                        let worker = crate::runtime::sidecar_io().ok();
                                        for batch in batches {
                                            Self::transfer_sidecar_batch(
                                                batch,
                                                &mut bounces[0],
                                                active_streams,
                                                io,
                                                worker,
                                                numa_target,
                                                timings,
                                            )?;
                                        }
                                    }
                                    Ok(())
                                })();
                                let mut inner_result = dma_body;
                                for &raw_stream in &streams[..stream_count] {
                                    inner_result = inner_result.and(unsafe {
                                        crate::driver::cuStreamDestroy_v2(raw_stream)
                                    });
                                }
                                inner_result
                            },
                        )
                    }
                    Err(err) => Err(err),
                };
                group_result.and(ctx_guard.leave())?;
            }
            Ok(())
        })();
        let unreg_start = Instant::now();
        reg_state.cleanup(&bounces, unregister_bounce_in_context);
        timings.host_reg += unreg_start.elapsed();
        let rel_start = Instant::now();
        let [buf_a, buf_b] = bounces;
        crate::runtime::must_complete(buf_a.release());
        crate::runtime::must_complete(buf_b.release());
        timings.host_reg += rel_start.elapsed();
        all_groups_result
    }

    fn copy_sidecar_host(
        &self,
        allocation: &AllocationContent,
        io: SidecarIoOpts<'_>,
        timings: &mut SidecarTransferTimings,
    ) -> Result<()> {
        let file_offset = *self
            .offsets
            .get(&allocation.id)
            .ok_or(CUDA_ERROR_INVALID_HANDLE)? as u64;
        let map_start = Instant::now();
        let mut address = 0;
        unsafe { crate::driver::cuMemAddressReserve(&mut address, allocation.size, 0, 0, 0) }
            .inspect_err(|err| {
                eprintln!(
                    "cuinterpose: copy_sidecar_host cuMemAddressReserve failed (size={}, load={}): {err}",
                    allocation.size, io.load,
                );
            })?;
        let mut mapped = false;
        let transfer = (|| -> Result<()> {
            unsafe {
                crate::driver::cuMemMap(
                    address,
                    allocation.size,
                    0,
                    allocation.driver.ok_or(CUDA_ERROR_INVALID_HANDLE)?,
                    0,
                )
            }
            .inspect_err(|err| {
                eprintln!(
                    "cuinterpose: copy_sidecar_host cuMemMap failed (size={}, node={}, load={}): {err}",
                    allocation.size, allocation.properties.location.id, io.load,
                );
            })?;
            mapped = true;
            let access = CUmemAccessDesc {
                location: allocation.properties.location,
                flags: CUmemAccess_flags::CU_MEM_ACCESS_FLAGS_PROT_READWRITE,
            };
            unsafe { crate::driver::cuMemSetAccess(address, allocation.size, &access, 1) }
                .inspect_err(|err| {
                    eprintln!(
                        "cuinterpose: copy_sidecar_host cuMemSetAccess failed (size={}, node={}, load={}): {err}",
                        allocation.size, allocation.properties.location.id, io.load,
                    );
                })?;
            timings.temp_map += map_start.elapsed();
            timings.batches += 1;
            if io.load {
                let io_start = Instant::now();
                if let Ok(worker) = crate::runtime::sidecar_io() {
                    worker.read_parallel(
                        io.file.as_raw_fd(),
                        address as usize,
                        allocation.size,
                        file_offset,
                        io.page_size,
                        None,
                    )?;
                } else {
                    let dst = unsafe {
                        std::slice::from_raw_parts_mut(address as usize as *mut u8, allocation.size)
                    };
                    read_exact_at_chunked(io.file, dst, file_offset)?;
                }
                timings.io_wait += io_start.elapsed();
                if io.punch_holes {
                    let punch_start = Instant::now();
                    punch_file_hole(io.file, file_offset, allocation.size as u64, io.page_size);
                    timings.hole_punch += punch_start.elapsed();
                }
            } else {
                let io_start = Instant::now();
                let step_throttled = if let Ok(worker) = crate::runtime::sidecar_io() {
                    let host_ptr = address as usize;
                    worker.write_parallel(io, host_ptr, allocation.size, file_offset, None)?
                } else {
                    let src = unsafe {
                        std::slice::from_raw_parts(address as usize as *const u8, allocation.size)
                    };
                    write_all_at_chunked(io.file, io.watermark, src, file_offset)?
                };
                timings.io_wait += io_start.elapsed();
                timings.throttled += step_throttled;
            }
            Ok(())
        })();
        let mut result = transfer;
        let unmap_start = Instant::now();
        if mapped {
            result = result.and(unsafe { crate::driver::cuMemUnmap(address, allocation.size) });
        }
        let final_res =
            result.and(unsafe { crate::driver::cuMemAddressFree(address, allocation.size) });
        timings.temp_map += unmap_start.elapsed();
        final_res
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::memory::{ProcessState, checkpoint};
    use crate::runtime;

    #[test]
    fn load_acknowledged_releases_arena_after_runtime_failure() {
        const CHILD: &str = "CUINTERPOSE_ARENA_CLEANUP_TEST";
        if std::env::var_os(CHILD).is_none() {
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "memory::host_carrier::tests::load_acknowledged_releases_arena_after_runtime_failure",
                ])
                .env(CHILD, "1")
                .output()
                .unwrap();
            assert!(output.status.success(), "{output:?}");
            return;
        }

        let mut state = ProcessState::new(unsafe { libc::getpid() } as u32);
        state.arena = Some(Arena {
            size: os_page_size(),
            offsets: BTreeMap::new(),
        });
        runtime::install_for_test(state);

        // Hold the inherited mutex: a fork child must reject ownership before
        // attempting to lock it or clearing its copy of the arena metadata.
        let guard = runtime::get().unwrap();
        runtime::RUNTIME_FAILED.store(true, Ordering::Release);
        let child = unsafe { libc::fork() };
        assert!(child >= 0);
        if child == 0 {
            unsafe { libc::alarm(2) };
            checkpoint::load_acknowledged();
            unsafe { libc::_exit(0) };
        }
        let mut status = 0;
        assert_eq!(unsafe { libc::waitpid(child, &mut status, 0) }, child);
        assert_eq!(status, 0, "fork child must leave the arena and mutex alone");
        drop(guard);

        assert!(matches!(runtime::ready(), Err(Error::RuntimeFailed)));
        assert!(matches!(runtime::get(), Err(Error::RuntimeFailed)));
        assert!(runtime::has_arena_for_test());
        checkpoint::load_acknowledged();
        assert!(!runtime::has_arena_for_test());
        checkpoint::load_acknowledged();
        assert!(matches!(runtime::ready(), Err(Error::RuntimeFailed)));
        assert!(matches!(runtime::get(), Err(Error::RuntimeFailed)));
    }

    #[test]
    fn sidecar_window_and_dma_stream_parsers_clamp_safely() {
        assert_eq!(parse_sidecar_window_bytes(None), 2048 * 1024 * 1024);
        assert_eq!(parse_sidecar_window_bytes(Some("8")), 64 * 1024 * 1024);
        assert_eq!(parse_sidecar_window_bytes(Some("1024")), 1024 * 1024 * 1024);
        assert_eq!(parse_dma_stream_count(None), 4);
        assert_eq!(parse_dma_stream_count(Some("0")), 4);
        assert_eq!(parse_dma_stream_count(Some("8")), 8);
        assert_eq!(parse_dma_stream_count(Some("99")), 16);
    }

    #[test]
    fn sidecar_slicing_batching_io_and_hole_punch_invariants() {
        let mib256 = 256 * 1024 * 1024usize;
        let gib = 1024 * 1024 * 1024usize;
        let segments = [(0x8000_0000u64, 0u64, 5 * mib256)];
        let slices = split_sidecar_slices(&segments, mib256).unwrap();
        assert_eq!(slices.len(), 5);
        assert_eq!(slices[0].dev_addr, 0x8000_0000);
        assert_eq!(slices[4].file_offset, (4 * mib256) as u64);

        let batches = batch_sidecar_slices(&slices, gib);
        assert_eq!(batches.len(), 2);
        assert_eq!(batches[0].len(), 4);
        assert_eq!(batches[1].len(), 1);

        let page_size = os_page_size();
        let path = std::env::temp_dir().join(format!(
            "cuinterpose-sidecar-test-{}-{}",
            std::process::id(),
            page_size
        ));
        let file = std::fs::OpenOptions::new()
            .create(true)
            .truncate(true)
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        let total = page_size * 4;
        let mut payload = vec![0u8; total];
        for (i, b) in payload.iter_mut().enumerate() {
            *b = ((i / page_size) as u8).wrapping_add(0x41);
        }
        write_all_at_chunked(&file, None, &payload, 0).unwrap();

        // Punch pages [1..3), leaving page 0 and page 3 untouched even with unaligned bounds.
        punch_file_hole(
            &file,
            (page_size - 128) as u64,
            (2 * page_size + 200) as u64,
            page_size,
        );
        assert_eq!(file.metadata().unwrap().len(), total as u64);

        let mut head = vec![0u8; page_size];
        let mut tail = vec![0u8; page_size];
        read_exact_at_chunked(&file, &mut head, 0).unwrap();
        read_exact_at_chunked(&file, &mut tail, (3 * page_size) as u64).unwrap();
        assert_eq!(head, &payload[..page_size]);
        assert_eq!(tail, &payload[3 * page_size..]);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn ordered_sidecar_indices_groups_host_then_context_device_contiguously() {
        let make =
            |id_byte: u8, loc_type: CUmemLocationType, ctx: usize, dev: i32| AllocationContent {
                id: [id_byte; 16],
                driver: Some(1),
                size: 4096,
                properties: CUmemAllocationProp {
                    location: cudarc::driver::sys::CUmemLocation {
                        type_: loc_type,
                        id: dev,
                    },
                    ..unsafe { std::mem::zeroed() }
                },
                shared: false,
                home_device: None,
                mapped_devices: Vec::new(),
                context: ctx,
            };
        let items = [
            make(3, CUmemLocationType::CU_MEM_LOCATION_TYPE_DEVICE, 2, 1),
            make(9, CUmemLocationType::CU_MEM_LOCATION_TYPE_HOST_NUMA, 5, 0),
            make(1, CUmemLocationType::CU_MEM_LOCATION_TYPE_DEVICE, 1, 0),
            make(2, CUmemLocationType::CU_MEM_LOCATION_TYPE_DEVICE, 2, 0),
            make(4, CUmemLocationType::CU_MEM_LOCATION_TYPE_DEVICE, 2, 0),
        ];
        let order = ordered_sidecar_indices(&items);
        assert_eq!(order, vec![1, 2, 3, 4, 0]);

        let mut offsets = BTreeMap::new();
        let mut size = 0usize;
        for &idx in &order {
            offsets.insert(items[idx].id, size);
            size += items[idx].size;
        }
        let arena = Arena { size, offsets };
        arena.verify_contiguous_write_order(&items, &order).unwrap();

        // Intra-group reversal within (ctx=2, dev=0) or host/device ordering drift must be
        // rejected so sidecar live streaming never observes sparse gaps ahead of unwritten offsets.
        let scrambled_intra_group = vec![1, 2, 4, 3, 0];
        assert!(
            arena
                .verify_contiguous_write_order(&items, &scrambled_intra_group)
                .is_err()
        );

        let bad_order = vec![2, 1, 3, 4, 0];
        let mut bad_offsets = BTreeMap::new();
        let mut bad_size = 0usize;
        for &idx in &bad_order {
            bad_offsets.insert(items[idx].id, bad_size);
            bad_size += items[idx].size;
        }
        let bad_arena = Arena {
            size: bad_size,
            offsets: bad_offsets,
        };
        assert!(
            bad_arena
                .verify_contiguous_write_order(&items, &bad_order)
                .is_err()
        );
    }

    #[test]
    fn ping_pong_batches_overlap_save_and_restore_in_strict_order() {
        const CHILD: &str = "CUINTERPOSE_PINGPONG_WORKER_TEST";
        if std::env::var_os(CHILD).is_none() {
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "memory::host_carrier::tests::ping_pong_batches_overlap_save_and_restore_in_strict_order",
                ])
                .env(CHILD, "1")
                .output()
                .unwrap();
            assert!(output.status.success(), "{output:?}");
            return;
        }

        let page_size = os_page_size();
        let slice_len = page_size * 4;
        let window_len = slice_len * 2;
        let total_len = slice_len * 7; // 7 slices across 4 batches (2, 2, 2, 1)

        let mut src_vram = vec![0u8; total_len];
        for (i, b) in src_vram.iter_mut().enumerate() {
            *b = ((i * 29 + 11) & 0xff) as u8;
        }

        let segments = [(0u64, 0u64, total_len)];
        let slices = split_sidecar_slices(&segments, slice_len).unwrap();
        let batches = batch_sidecar_slices(&slices, window_len);
        assert_eq!(batches.len(), 4);

        let path = std::env::temp_dir().join(format!(
            "cuinterpose-pingpong-test-{}-{}",
            std::process::id(),
            page_size
        ));
        let wm_path = std::env::temp_dir().join(format!(
            "cuinterpose-pingpong-test-{}-{}.wm",
            std::process::id(),
            page_size
        ));
        let file = std::fs::OpenOptions::new()
            .create(true)
            .truncate(true)
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        let wm_file = std::fs::OpenOptions::new()
            .create(true)
            .truncate(true)
            .read(true)
            .write(true)
            .open(&wm_path)
            .unwrap();
        pwrite_all_at(wm_file.as_raw_fd(), &0u64.to_le_bytes(), 0, "init wm").unwrap();

        let worker = runtime::sidecar_io().unwrap();
        let threads_before = std::fs::read_dir("/proc/self/task").unwrap().count();

        let mut bounces = [
            BounceBuffer::alloc(window_len).unwrap(),
            BounceBuffer::alloc(window_len).unwrap(),
        ];

        // 1. Ping-pong save (DtoH -> sidecar file) across 4 batches using pre-spawned worker.
        let mut seen_save_offsets = Vec::new();
        let mut save_timings = SidecarTransferTimings::default();
        Arena::run_ping_pong_batches(
            &batches,
            &mut bounces,
            SidecarIoOpts {
                file: &file,
                watermark: Some(&wm_file),
                page_size,
                load: false,
                punch_holes: false,
            },
            worker,
            None,
            &mut save_timings,
            |batch, buf| {
                // Verify no transient thread was spawned during ping-pong batching.
                assert_eq!(
                    std::fs::read_dir("/proc/self/task").unwrap().count(),
                    threads_before
                );
                let batch_off = batch[0].file_offset;
                seen_save_offsets.push(batch_off);
                for slice in batch {
                    let rel = usize::try_from(slice.file_offset - batch_off).unwrap();
                    let dev = usize::try_from(slice.dev_addr).unwrap();
                    buf.as_mut_slice(rel + slice.len)[rel..rel + slice.len]
                        .copy_from_slice(&src_vram[dev..dev + slice.len]);
                }
                Ok(())
            },
        )
        .unwrap();
        assert!(!save_timings.dma.is_zero() || !save_timings.io_wait.is_zero());

        assert_eq!(
            seen_save_offsets,
            vec![
                0,
                (2 * slice_len) as u64,
                (4 * slice_len) as u64,
                (6 * slice_len) as u64
            ]
        );
        let mut on_disk = vec![0u8; total_len];
        read_exact_at_chunked(&file, &mut on_disk, 0).unwrap();
        assert_eq!(on_disk, src_vram);
        let mut wm_bytes = [0u8; 8];
        read_exact_at_chunked(&wm_file, &mut wm_bytes, 0).unwrap();
        assert_eq!(u64::from_le_bytes(wm_bytes), total_len as u64);

        // 2. Ping-pong restore (sidecar file -> HtoD + hole punch) across 4 batches.
        let mut dst_vram = vec![0u8; total_len];
        let mut load_timings = SidecarTransferTimings::default();
        Arena::run_ping_pong_batches(
            &batches,
            &mut bounces,
            SidecarIoOpts {
                file: &file,
                watermark: None,
                page_size,
                load: true,
                punch_holes: true,
            },
            worker,
            None,
            &mut load_timings,
            |batch, buf| {
                assert_eq!(
                    std::fs::read_dir("/proc/self/task").unwrap().count(),
                    threads_before
                );
                let batch_off = batch[0].file_offset;
                for slice in batch {
                    let rel = usize::try_from(slice.file_offset - batch_off).unwrap();
                    let dev = usize::try_from(slice.dev_addr).unwrap();
                    dst_vram[dev..dev + slice.len]
                        .copy_from_slice(&buf.as_slice(rel + slice.len)[rel..rel + slice.len]);
                }
                Ok(())
            },
        )
        .unwrap();
        assert!(!load_timings.dma.is_zero() || !load_timings.io_wait.is_zero());

        assert_eq!(dst_vram, src_vram);
        assert_eq!(file.metadata().unwrap().len(), total_len as u64);

        let [b0, b1] = bounces;
        b0.release().unwrap();
        b1.release().unwrap();
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(&wm_path);
    }

    #[test]
    fn write_all_at_chunked_commits_multi_block_sidecar_watermark() {
        let dir =
            std::env::temp_dir().join(format!("cuinterpose-wm-chunk-test-{}", std::process::id()));
        let _ = std::fs::create_dir_all(&dir);
        let carrier_path = dir.join("carrier.bin");
        let wm_path = dir.join("carrier.bin.wm");
        let carrier = std::fs::OpenOptions::new()
            .create(true)
            .truncate(true)
            .read(true)
            .write(true)
            .open(&carrier_path)
            .unwrap();
        let wm = std::fs::OpenOptions::new()
            .create(true)
            .truncate(true)
            .read(true)
            .write(true)
            .open(&wm_path)
            .unwrap();
        pwrite_all_at(wm.as_raw_fd(), &0u64.to_le_bytes(), 0, "init wm").unwrap();

        // Span two full 16 MiB blocks plus a 1 MiB tail (33 MiB total).
        let total = 2 * SIDECAR_IO_BLOCK_BYTES + 1024 * 1024;
        let payload = vec![0xa5u8; total];
        write_all_at_chunked(&carrier, Some(&wm), &payload, 0).unwrap();

        let mut wm_bytes = [0u8; 8];
        read_exact_at_chunked(&wm, &mut wm_bytes, 0).unwrap();
        assert_eq!(u64::from_le_bytes(wm_bytes), total as u64);

        let _ = std::fs::remove_file(&carrier_path);
        let _ = std::fs::remove_file(&wm_path);
        let _ = std::fs::remove_dir(&dir);
    }

    #[test]
    fn sidecar_read_threads_double_buffer_and_parallel_subranges_invariants() {
        assert_eq!(parse_sidecar_read_threads(None), 4);
        assert_eq!(parse_sidecar_read_threads(Some("")), 4);
        assert_eq!(parse_sidecar_read_threads(Some("invalid")), 4);
        assert_eq!(parse_sidecar_read_threads(Some("0")), 1);
        assert_eq!(parse_sidecar_read_threads(Some("1")), 1);
        assert_eq!(parse_sidecar_read_threads(Some("4")), 4);
        assert_eq!(parse_sidecar_read_threads(Some("8")), 8);
        assert_eq!(parse_sidecar_read_threads(Some("64")), 8);

        assert!(parse_sidecar_double_buffer(None));
        assert!(parse_sidecar_double_buffer(Some("true")));
        assert!(!parse_sidecar_double_buffer(Some("0")));
        assert!(!parse_sidecar_double_buffer(Some("false")));
        assert!(!parse_sidecar_double_buffer(Some("no")));
        assert!(!parse_sidecar_double_buffer(Some("off")));

        let gib = 1024 * 1024 * 1024usize;
        let mib256 = 256 * 1024 * 1024usize;
        let page = 4096usize;
        // Double-buffer enabled: 2 GiB budget splits into two 1 GiB ping-pong buffers.
        assert_eq!(
            plan_sidecar_bounce_buffers(2 * gib, 4 * gib, page, true),
            (gib, gib)
        );
        // Kill-switch engaged: falls back to single-buffer serial mode.
        assert_eq!(
            plan_sidecar_bounce_buffers(2 * gib, 4 * gib, page, false),
            (2 * gib, page)
        );

        // 1 GiB window with 4 readers splits into 4 disjoint 256 MiB sub-ranges.
        let (ranges, count) =
            split_parallel_read_ranges(0x1000_0000, gib, 0x2000_0000, 4, page).unwrap();
        assert_eq!(count, 4);
        for (idx, &range) in ranges.iter().enumerate().take(4) {
            assert_eq!(
                range,
                ReadSubrange {
                    buf_ptr: 0x1000_0000 + idx * mib256,
                    len: mib256,
                    file_offset: 0x2000_0000 + (idx * mib256) as u64,
                }
            );
        }
    }

    #[test]
    fn parallel_pread_and_decoupled_hole_punch_preserve_dma_completion_invariant() {
        static PUNCH_EVENTS: Mutex<Vec<(u64, u64)>> = Mutex::new(Vec::new());
        static DMA_COMPLETED_OFFSETS: Mutex<Vec<u64>> = Mutex::new(Vec::new());

        fn record_and_punch(fd: RawFd, offset: u64, len: u64, page_size: usize) {
            // Invariant check: when hole punch runs for batch `offset`, that batch's
            // HtoD DMA (`run_dma`) MUST already appear in `DMA_COMPLETED_OFFSETS`.
            let completed = DMA_COMPLETED_OFFSETS.lock().unwrap().clone();
            assert!(
                completed.contains(&offset),
                "batch at offset {offset} punched before HtoD DMA completed (completed={completed:?})"
            );
            // Simulate non-trivial tmpfs hole-punch latency off the pread64 critical path.
            std::thread::sleep(Duration::from_millis(5));
            punch_file_hole_raw(fd, offset, len, page_size);
            PUNCH_EVENTS.lock().unwrap().push((offset, len));
        }

        PUNCH_EVENTS.lock().unwrap().clear();
        DMA_COMPLETED_OFFSETS.lock().unwrap().clear();

        let page_size = os_page_size();
        let slice_len = page_size * 8; // 8 pages per slice -> 16 pages per window -> 4 pages per reader
        let window_len = slice_len * 2;
        let total_len = window_len * 4;

        let mut expected = vec![0u8; total_len];
        for (i, b) in expected.iter_mut().enumerate() {
            *b = ((i * 37 + 19) & 0xff) as u8;
        }
        let segments = [(0u64, 0u64, total_len)];
        let slices = split_sidecar_slices(&segments, slice_len).unwrap();
        let batches = batch_sidecar_slices(&slices, window_len);
        assert_eq!(batches.len(), 4);

        let path = std::env::temp_dir().join(format!(
            "cuinterpose-rst1-punch-order-test-{}",
            std::process::id()
        ));
        let file = std::fs::OpenOptions::new()
            .create(true)
            .truncate(true)
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        write_all_at_chunked(&file, None, &expected, 0).unwrap();

        let worker = SidecarIoWorker::spawn_with_options(4, record_and_punch).unwrap();
        let mut bounces = [
            BounceBuffer::alloc(window_len).unwrap(),
            BounceBuffer::alloc(window_len).unwrap(),
        ];
        let mut restored = vec![0u8; total_len];
        let mut timings = SidecarTransferTimings::default();

        Arena::run_ping_pong_batches(
            &batches,
            &mut bounces,
            SidecarIoOpts {
                file: &file,
                watermark: None,
                page_size,
                load: true,
                punch_holes: true,
            },
            &worker,
            None,
            &mut timings,
            |batch, buf| {
                let batch_off = batch[0].file_offset;
                // Before HtoD finishes, this batch MUST NOT have been punched yet!
                assert!(
                    !PUNCH_EVENTS
                        .lock()
                        .unwrap()
                        .iter()
                        .any(|&(off, _)| off == batch_off),
                    "batch at offset {batch_off} was punched while HtoD DMA was still running"
                );
                for slice in batch {
                    let rel = usize::try_from(slice.file_offset - batch_off).unwrap();
                    let dev = usize::try_from(slice.dev_addr).unwrap();
                    restored[dev..dev + slice.len]
                        .copy_from_slice(&buf.as_slice(rel + slice.len)[rel..rel + slice.len]);
                }
                DMA_COMPLETED_OFFSETS.lock().unwrap().push(batch_off);
                Ok(())
            },
        )
        .unwrap();

        assert_eq!(restored, expected);
        let punches = PUNCH_EVENTS.lock().unwrap().clone();
        assert_eq!(
            punches,
            vec![
                (0, window_len as u64),
                (window_len as u64, window_len as u64),
                ((2 * window_len) as u64, window_len as u64),
                ((3 * window_len) as u64, window_len as u64),
            ]
        );
        assert!(!timings.hole_punch.is_zero());

        let [b0, b1] = bounces;
        b0.release().unwrap();
        b1.release().unwrap();
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn batched_contiguous_va_set_access_and_unmap_cover_full_and_partial_cleanup() {
        let make_alloc = |id_byte: u8, handle: u64, size: usize| AllocationContent {
            id: [id_byte; 16],
            driver: Some(handle),
            size,
            properties: unsafe { std::mem::zeroed() },
            shared: false,
            home_device: Some(0),
            mapped_devices: Vec::new(),
            context: 1,
        };
        let owned = [
            make_alloc(1, 10, 4096),
            make_alloc(2, 20, 8192),
            make_alloc(3, 30, 4096),
            make_alloc(4, 40, 16384),
            make_alloc(5, 50, 4096),
        ];
        let refs: Vec<&AllocationContent> = owned.iter().collect();
        let total = 36864usize;

        // 1. Full 5-allocation success: 5 cuMemMap calls, 1 cuMemSetAccess, 1 cuMemUnmap, 1 cuMemAddressFree.
        let mut map_calls = Vec::new();
        let mut set_access_calls = Vec::new();
        let mut unmap_calls = Vec::new();
        let mut free_calls = Vec::new();
        let mut timings = SidecarTransferTimings::default();
        Arena::map_contiguous_group_and_run(
            &refs,
            total,
            &mut timings,
            ContiguousVmmOps {
                reserve_va: |sz| {
                    assert_eq!(sz, total);
                    Ok(0x5000_0000)
                },
                map_alloc: |addr, sz, h| {
                    map_calls.push((addr, sz, h));
                    Ok(())
                },
                set_access: |base, sz| {
                    set_access_calls.push((base, sz));
                    Ok(())
                },
                unmap_va: |base, sz| {
                    unmap_calls.push((base, sz));
                    Ok(())
                },
                free_va: |base, sz| {
                    free_calls.push((base, sz));
                    Ok(())
                },
            },
            |base, _| {
                assert_eq!(base, 0x5000_0000);
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(map_calls.len(), 5);
        assert_eq!(set_access_calls, vec![(0x5000_0000, total)]);
        assert_eq!(unmap_calls, vec![(0x5000_0000, total)]);
        assert_eq!(free_calls, vec![(0x5000_0000, total)]);

        // 2. Partial cuMemMap failure on allocation index 3 (after mapping 4096 + 8192 + 4096 = 16384 bytes):
        //    0 cuMemSetAccess calls, 1 cuMemUnmap(base, 16384), 1 cuMemAddressFree(base, total).
        let mut partial_set_access = 0usize;
        let mut partial_unmaps = Vec::new();
        let mut partial_frees = Vec::new();
        let mut attempt = 0usize;
        let err = Arena::map_contiguous_group_and_run(
            &refs,
            total,
            &mut timings,
            ContiguousVmmOps {
                reserve_va: |_| Ok(0x6000_0000),
                map_alloc: |_, _, _| {
                    if attempt == 3 {
                        return Err(Error::from(CUDA_ERROR_OUT_OF_MEMORY));
                    }
                    attempt += 1;
                    Ok(())
                },
                set_access: |_, _| {
                    partial_set_access += 1;
                    Ok(())
                },
                unmap_va: |base, sz| {
                    partial_unmaps.push((base, sz));
                    Ok(())
                },
                free_va: |base, sz| {
                    partial_frees.push((base, sz));
                    Ok(())
                },
            },
            |_, _| unreachable!("body must not run when cuMemMap fails"),
        );
        assert!(matches!(err, Err(Error::Cuda(CUDA_ERROR_OUT_OF_MEMORY))));
        assert_eq!(partial_set_access, 0);
        assert_eq!(partial_unmaps, vec![(0x6000_0000, 16384)]);
        assert_eq!(partial_frees, vec![(0x6000_0000, total)]);

        // 3. Failure on first cuMemMap (mapped_bytes == 0): cuMemUnmap must be skipped, VA still freed.
        let mut zero_unmaps = 0usize;
        let mut zero_frees = Vec::new();
        let err0 = Arena::map_contiguous_group_and_run(
            &refs,
            total,
            &mut timings,
            ContiguousVmmOps {
                reserve_va: |_| Ok(0x7000_0000),
                map_alloc: |_, _, _| Err(Error::from(CUDA_ERROR_INVALID_HANDLE)),
                set_access: |_, _| unreachable!(),
                unmap_va: |_, _| {
                    zero_unmaps += 1;
                    Ok(())
                },
                free_va: |base, sz| {
                    zero_frees.push((base, sz));
                    Ok(())
                },
            },
            |_, _| unreachable!(),
        );
        assert!(matches!(err0, Err(Error::Cuda(CUDA_ERROR_INVALID_HANDLE))));
        assert_eq!(zero_unmaps, 0);
        assert_eq!(zero_frees, vec![(0x7000_0000, total)]);
    }

    #[test]
    fn candidate_host_numa_nodes_prioritizes_live_device_then_saved_and_deduplicates() {
        // Cross-socket restore: saved on NUMA 1, target GPU live on NUMA 0, online host [0, 1].
        assert_eq!(
            candidate_host_numa_nodes(1, Some(0), &[0], &[0, 0, 0, 0], &[0, 1]),
            vec![0, 1]
        );
        // Cross-socket restore: saved on NUMA 0, target GPU live on NUMA 1, online host [0, 1].
        assert_eq!(
            candidate_host_numa_nodes(0, Some(1), &[1], &[1, 1, 1, 1], &[0, 1]),
            vec![1, 0]
        );
        // Multi-socket host (NUMA 2 saved, target GPU live on NUMA 1, mapped to NUMA 3, online [0..4)).
        assert_eq!(
            candidate_host_numa_nodes(2, Some(1), &[3, 1], &[1, 3], &[0, 1, 2, 3]),
            vec![1, 2, 3, 0]
        );
        // Non-NUMA system (-1 clamped to 0) and negative saved_id safely ignored.
        assert_eq!(
            candidate_host_numa_nodes(-1, Some(-1), &[], &[], &[]),
            vec![0]
        );
    }

    #[test]
    fn live_gpu_uuid_procfs_sysfs_numa_and_online_nodes_resolve_cleanly() {
        let raw_uuid: [u8; 16] = [
            0x26, 0x3b, 0x7d, 0x29, 0xde, 0xcc, 0xd2, 0xf1, 0x92, 0xd1, 0x15, 0x13, 0x80, 0x14,
            0x87, 0xc4,
        ];
        let formatted = format_gpu_uuid(&raw_uuid);
        assert_eq!(formatted, "GPU-263b7d29-decc-d2f1-92d1-1513801487c4");
        assert_eq!(
            normalize_pci_bdf("00000000:85:00.0\0"),
            Some("0000:85:00.0".to_string())
        );
        assert_eq!(
            normalize_pci_bdf("0000:05:00.0\n"),
            Some("0000:05:00.0".to_string())
        );

        let root = std::env::temp_dir().join(format!(
            "cuinterpose-live-gpu-numa-test-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&root);
        let proc_gpus = root.join("proc_gpus");
        let sys_pci = root.join("sys_pci");
        let sys_nodes = root.join("sys_nodes");

        let gpu_proc_dir = proc_gpus.join("00000000:85:00.0");
        let gpu_sys_dir = sys_pci.join("0000:85:00.0");
        std::fs::create_dir_all(&gpu_proc_dir).unwrap();
        std::fs::create_dir_all(&gpu_sys_dir).unwrap();
        std::fs::create_dir_all(sys_nodes.join("node1")).unwrap();
        std::fs::create_dir_all(sys_nodes.join("node0")).unwrap();
        std::fs::write(sys_nodes.join("online"), "0-1\n").unwrap();

        std::fs::write(
            gpu_proc_dir.join("information"),
            format!("Model: NVIDIA L4\nGPU UUID: {formatted}\nBus Location: 00000000:85:00.0\n"),
        )
        .unwrap();
        std::fs::write(gpu_sys_dir.join("numa_node"), "1\n").unwrap();

        assert_eq!(
            lookup_live_gpu_numa_from_roots(&formatted, &proc_gpus, &sys_pci),
            Some(1)
        );
        // Single-socket kernel sentinel (-1) clamps to 0 instead of falling back to stale cache.
        std::fs::write(gpu_sys_dir.join("numa_node"), "-1\n").unwrap();
        assert_eq!(
            lookup_live_gpu_numa_from_roots(&formatted, &proc_gpus, &sys_pci),
            Some(0)
        );
        assert_eq!(online_host_numa_nodes_from_dir(&sys_nodes), vec![0, 1]);

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn default_sidecar_window_scales_by_local_peer_ranks_and_honors_override() {
        assert_eq!(default_sidecar_window_mib_for_peers(0), 2048);
        assert_eq!(default_sidecar_window_mib_for_peers(1), 2048);
        assert_eq!(default_sidecar_window_mib_for_peers(2), 2048);
        assert_eq!(default_sidecar_window_mib_for_peers(4), 1024);
        assert_eq!(default_sidecar_window_mib_for_peers(8), 512);
        assert_eq!(default_sidecar_window_mib_for_peers(16), 256);
        assert_eq!(default_sidecar_window_mib_for_peers(32), 256);

        // Unset, zero, or invalid env values default to 1 peer (full 2048 MiB for vLLM).
        assert_eq!(parse_local_peer_count_from_env(|_| None::<&str>), 1);
        assert_eq!(
            parse_local_peer_count_from_env(|k| match k {
                "LOCAL_WORLD_SIZE" => Some("0"),
                "SLURM_LOCAL_TASKS" => Some("invalid"),
                _ => None,
            }),
            1
        );

        // Each launcher env var is recognized and clamped to 1..=16.
        for env_name in [
            "LOCAL_WORLD_SIZE",
            "OMPI_COMM_WORLD_LOCAL_SIZE",
            "MPI_LOCALNRANKS",
            "SLURM_LOCAL_TASKS",
            "SLURM_NTASKS_PER_NODE",
        ] {
            let peers = parse_local_peer_count_from_env(|k| (k == env_name).then_some(" 8 "));
            assert_eq!(peers, 8, "expected 8 peers for {env_name}");
            assert_eq!(
                resolve_sidecar_window_bytes(None, peers),
                512 * 1024 * 1024,
                "8 ranks must cap per-rank window to 512 MiB (4 GiB total)"
            );
        }
        assert_eq!(
            parse_local_peer_count_from_env(|k| (k == "LOCAL_WORLD_SIZE").then_some("64")),
            64
        );
        assert_eq!(
            parse_local_peer_count_from_env(|k| (k == "LOCAL_WORLD_SIZE").then_some("128")),
            64
        );
        // Precedence: LOCAL_WORLD_SIZE wins when multiple launcher variables are set,
        // while empty/invalid higher-priority entries fall through cleanly.
        assert_eq!(
            parse_local_peer_count_from_env(|k| match k {
                "LOCAL_WORLD_SIZE" => Some("4"),
                "SLURM_NTASKS_PER_NODE" => Some("8"),
                _ => None,
            }),
            4
        );
        assert_eq!(
            parse_local_peer_count_from_env(|k| match k {
                "LOCAL_WORLD_SIZE" => Some(""),
                "OMPI_COMM_WORLD_LOCAL_SIZE" => Some("8"),
                _ => None,
            }),
            8
        );

        // Explicit CUINTERPOSE_SIDECAR_WINDOW_MIB always overrides multi-rank scaling.
        assert_eq!(
            resolve_sidecar_window_bytes(Some("2048"), 8),
            2048 * 1024 * 1024
        );
        assert_eq!(
            resolve_sidecar_window_bytes(Some("128"), 1),
            128 * 1024 * 1024
        );
        assert_eq!(
            resolve_sidecar_window_bytes(Some("16"), 8),
            64 * 1024 * 1024
        );
    }

    #[test]
    fn numa_grouped_ordering_clusters_sockets_and_preserves_contiguous_offsets() {
        let make =
            |id_byte: u8, loc_type: CUmemLocationType, ctx: usize, dev: i32| AllocationContent {
                id: [id_byte; 16],
                driver: Some(1),
                size: 4096,
                properties: CUmemAllocationProp {
                    location: cudarc::driver::sys::CUmemLocation {
                        type_: loc_type,
                        id: dev,
                    },
                    ..unsafe { std::mem::zeroed() }
                },
                shared: false,
                home_device: Some(dev),
                mapped_devices: Vec::new(),
                context: ctx,
            };

        // Interleaved contexts and devices across Socket 0 (devs 0, 2) and Socket 1 (devs 1, 3),
        // plus a HOST_NUMA allocation that must still precede all device groups.
        let items = [
            make(10, CUmemLocationType::CU_MEM_LOCATION_TYPE_DEVICE, 1, 1), // NUMA 1
            make(20, CUmemLocationType::CU_MEM_LOCATION_TYPE_DEVICE, 2, 0), // NUMA 0
            make(30, CUmemLocationType::CU_MEM_LOCATION_TYPE_HOST_NUMA, 9, 1),
            make(40, CUmemLocationType::CU_MEM_LOCATION_TYPE_DEVICE, 1, 2), // NUMA 0
            make(50, CUmemLocationType::CU_MEM_LOCATION_TYPE_DEVICE, 2, 3), // NUMA 1
            make(60, CUmemLocationType::CU_MEM_LOCATION_TYPE_DEVICE, 1, 0), // NUMA 0
        ];
        let mut src_numa = BTreeMap::new();
        src_numa.insert(0, Some(0));
        src_numa.insert(1, Some(1));
        src_numa.insert(2, Some(0));
        src_numa.insert(3, Some(1));

        let order = ordered_sidecar_indices_with_numa(&items, &src_numa);
        // Expected order:
        //   [2] HOST_NUMA (id=30)
        //   Socket 0: [5] (ctx=1, dev=0), [3] (ctx=1, dev=2), [1] (ctx=2, dev=0)
        //   Socket 1: [0] (ctx=1, dev=1), [4] (ctx=2, dev=3)
        assert_eq!(order, vec![2, 5, 3, 1, 0, 4]);

        let mut offsets = BTreeMap::new();
        let mut size = 0usize;
        for &idx in &order {
            offsets.insert(items[idx].id, size);
            size += items[idx].size;
        }
        let arena = Arena { size, offsets };
        arena
            .verify_contiguous_write_order_with_numa(&items, &order, &src_numa)
            .unwrap();

        // Simulate restore on a destination node where device->NUMA topology differs
        // (e.g., devs 0, 1 on NUMA 0 and devs 2, 3 on NUMA 1): load index validation must
        // still succeed and destination grouping must execute Socket 0 groups before Socket 1.
        let mut load_items = items.clone();
        for item in &mut load_items {
            item.driver = None;
        }
        let load_order = arena.ordered_load_indices(&load_items).unwrap();
        assert_eq!(load_order, order);

        let mut dst_numa = BTreeMap::new();
        dst_numa.insert(0, Some(0));
        dst_numa.insert(1, Some(0));
        dst_numa.insert(2, Some(1));
        dst_numa.insert(3, Some(1));
        let mut dst_groups: BTreeMap<DeviceGroupKey, Vec<u8>> = BTreeMap::new();
        for &idx in &load_order {
            let alloc = &load_items[idx];
            if alloc.properties.location.type_ != CUmemLocationType::CU_MEM_LOCATION_TYPE_HOST_NUMA
            {
                dst_groups
                    .entry(device_group_key(alloc, &dst_numa))
                    .or_default()
                    .push(alloc.id[0]);
            }
        }
        let group_keys: Vec<DeviceGroupKey> = dst_groups.keys().copied().collect();
        assert_eq!(
            group_keys,
            vec![
                (Some(0), 1, 0),
                (Some(0), 1, 1),
                (Some(0), 2, 0),
                (Some(1), 1, 2),
                (Some(1), 2, 3),
            ]
        );
    }

    #[test]
    fn bounce_registration_reuses_same_numa_and_discards_pages_on_cross_numa_transition() {
        let page_size = os_page_size();
        let buf_len = page_size * 4;
        let mut bounces = [
            BounceBuffer::alloc(buf_len).unwrap(),
            BounceBuffer::alloc(buf_len).unwrap(),
        ];
        let ptr0 = bounces[0].ptr as usize;
        let ptr1 = bounces[1].ptr as usize;

        let owner_ctx1 = BounceSlotRegistration {
            context: 0x1001,
            device: 0,
        };
        let owner_ctx2 = BounceSlotRegistration {
            context: 0x1002,
            device: 1,
        };
        let owner_sock1 = BounceSlotRegistration {
            context: 0x2001,
            device: 4,
        };

        let mut reg_calls: Vec<(usize, usize)> = Vec::new();
        let mut unreg_calls: Vec<(usize, BounceSlotRegistration)> = Vec::new();
        let mut discard_calls: Vec<(usize, usize)> = Vec::new();
        let mut state = BounceRegistrationState::new();

        // 1. Group 0 on Socket 0 (single-buffer, ctx 0x1001): registers slot 0 only.
        state
            .prepare_for_group(
                &mut bounces,
                BounceGroupSpec {
                    numa_target: Some(0),
                    owner: owner_ctx1,
                    use_ping_pong: false,
                },
                |ptr, len| {
                    reg_calls.push((ptr as usize, len));
                    Ok(())
                },
                |ptr, owner| unreg_calls.push((ptr as usize, owner)),
                |ptr, len| discard_calls.push((ptr as usize, len)),
            )
            .unwrap();
        assert_eq!(state.registered(), [true, false]);
        assert_eq!(state.slots, [Some(owner_ctx1), None]);
        assert_eq!(state.registered_numa, Some(Some(0)));
        assert_eq!(reg_calls, vec![(ptr0, buf_len)]);
        assert!(unreg_calls.is_empty());
        assert!(discard_calls.is_empty());

        // Fault non-zero bytes into both bounce buffers on Socket 0.
        bounces[0].as_mut_slice(buf_len).fill(0xAA);
        bounces[1].as_mut_slice(buf_len).fill(0xBB);

        // 2. Group 1 on Socket 0 (ping-pong, ctx 0x1002): reuses slot 0 preserving owner_ctx1
        //    and registers slot 1 under owner_ctx2.
        state
            .prepare_for_group(
                &mut bounces,
                BounceGroupSpec {
                    numa_target: Some(0),
                    owner: owner_ctx2,
                    use_ping_pong: true,
                },
                |ptr, len| {
                    reg_calls.push((ptr as usize, len));
                    Ok(())
                },
                |ptr, owner| unreg_calls.push((ptr as usize, owner)),
                |ptr, len| discard_calls.push((ptr as usize, len)),
            )
            .unwrap();
        assert_eq!(state.registered(), [true, true]);
        assert_eq!(state.slots, [Some(owner_ctx1), Some(owner_ctx2)]);
        assert_eq!(reg_calls, vec![(ptr0, buf_len), (ptr1, buf_len)]);
        assert!(unreg_calls.is_empty());
        assert!(discard_calls.is_empty());
        assert!(bounces[0].as_slice(buf_len).iter().all(|&b| b == 0xAA));

        // 3. Group 2 on Socket 0 (ping-pong): zero registration or unregistration overhead.
        state
            .prepare_for_group(
                &mut bounces,
                BounceGroupSpec {
                    numa_target: Some(0),
                    owner: owner_ctx2,
                    use_ping_pong: true,
                },
                |ptr, len| {
                    reg_calls.push((ptr as usize, len));
                    Ok(())
                },
                |ptr, owner| unreg_calls.push((ptr as usize, owner)),
                |ptr, len| discard_calls.push((ptr as usize, len)),
            )
            .unwrap();
        assert_eq!(reg_calls.len(), 2);
        assert!(unreg_calls.is_empty());
        assert!(discard_calls.is_empty());

        // 4. Group 3 transitions to Socket 1: unregisters each slot under its exact registering
        //    CUcontext, drops Socket-0 pages via real madvise(MADV_DONTNEED), and re-registers.
        state
            .prepare_for_group(
                &mut bounces,
                BounceGroupSpec {
                    numa_target: Some(1),
                    owner: owner_sock1,
                    use_ping_pong: true,
                },
                |ptr, len| {
                    reg_calls.push((ptr as usize, len));
                    Ok(())
                },
                |ptr, owner| unreg_calls.push((ptr as usize, owner)),
                |ptr, len| {
                    discard_calls.push((ptr as usize, len));
                    discard_bounce_pages(ptr, len);
                },
            )
            .unwrap();
        assert_eq!(state.registered(), [true, true]);
        assert_eq!(state.slots, [Some(owner_sock1), Some(owner_sock1)]);
        assert_eq!(state.registered_numa, Some(Some(1)));
        assert_eq!(unreg_calls, vec![(ptr0, owner_ctx1), (ptr1, owner_ctx2)]);
        assert_eq!(discard_calls, vec![(ptr0, buf_len), (ptr1, buf_len)]);
        assert_eq!(reg_calls.len(), 4);
        // Kernel must supply fresh zero-filled pages after MADV_DONTNEED on MAP_ANONYMOUS.
        assert!(bounces[0].as_slice(buf_len).iter().all(|&b| b == 0));
        assert!(bounces[1].as_slice(buf_len).iter().all(|&b| b == 0));

        // 5. Group 4 on Socket 1: reuses Socket-1 registrations with zero syscalls.
        state
            .prepare_for_group(
                &mut bounces,
                BounceGroupSpec {
                    numa_target: Some(1),
                    owner: owner_sock1,
                    use_ping_pong: false,
                },
                |ptr, len| {
                    reg_calls.push((ptr as usize, len));
                    Ok(())
                },
                |ptr, owner| unreg_calls.push((ptr as usize, owner)),
                |ptr, len| discard_calls.push((ptr as usize, len)),
            )
            .unwrap();
        assert_eq!(reg_calls.len(), 4);
        assert_eq!(unreg_calls.len(), 2);
        assert_eq!(discard_calls.len(), 2);

        // 6. Outer cleanup unregisters both active slots before munmap.
        state.cleanup(&bounces, |ptr, owner| {
            unreg_calls.push((ptr as usize, owner))
        });
        assert_eq!(state.registered(), [false, false]);
        assert_eq!(state.registered_numa, None);
        assert_eq!(
            unreg_calls,
            vec![
                (ptr0, owner_ctx1),
                (ptr1, owner_ctx2),
                (ptr0, owner_sock1),
                (ptr1, owner_sock1),
            ]
        );

        // 7. Partial registration failure on slot 1 leaves slot 0 tracked for guaranteed cleanup.
        let mut partial_state = BounceRegistrationState::new();
        let err = partial_state.prepare_for_group(
            &mut bounces,
            BounceGroupSpec {
                numa_target: Some(0),
                owner: owner_ctx1,
                use_ping_pong: true,
            },
            |ptr, _| {
                if ptr as usize == ptr1 {
                    Err(Error::from(CUDA_ERROR_OUT_OF_MEMORY))
                } else {
                    Ok(())
                }
            },
            |_, _| unreachable!(),
            |_, _| unreachable!(),
        );
        assert!(matches!(err, Err(Error::Cuda(CUDA_ERROR_OUT_OF_MEMORY))));
        assert_eq!(partial_state.registered(), [true, false]);
        let mut partial_unreg = Vec::new();
        partial_state.cleanup(&bounces, |ptr, owner| {
            partial_unreg.push((ptr as usize, owner));
        });
        assert_eq!(partial_unreg, vec![(ptr0, owner_ctx1)]);

        let [b0, b1] = bounces;
        b0.release().unwrap();
        b1.release().unwrap();
    }

    #[test]
    fn bounce_unregister_binds_registering_context_and_skips_destroyed_context() {
        let fake_ptr = 0x5000usize as *mut c_void;
        let owner = BounceSlotRegistration {
            context: 0xabc0,
            device: 2,
        };

        // Valid registering context: switches from 0xdef0 -> 0xabc0, unregisters, restores 0xdef0.
        let active_ctx = std::cell::Cell::new(0xdef0usize);
        let mut unreg_under_ctx = Vec::new();
        unregister_with_context_ops(
            fake_ptr,
            owner,
            ContextUnregisterOps {
                get_current: || Ok(active_ctx.get() as *mut c_void),
                set_current: |ctx| {
                    active_ctx.set(ctx as usize);
                    Ok(())
                },
                check_current_valid: || Ok(()),
                primary_active: |_| unreachable!(),
                unregister_in_primary: |_, _| unreachable!(),
                unregister_current: |ptr| {
                    unreg_under_ctx.push((ptr as usize, active_ctx.get()));
                    Ok(())
                },
            },
        );
        assert_eq!(unreg_under_ctx, vec![(0x5000, 0xabc0)]);
        assert_eq!(active_ctx.get(), 0xdef0);

        // Destroyed explicit context: cuCtxSetCurrent fails -> skips cuMemHostUnregister safely.
        let mut unreg_destroyed = false;
        unregister_with_context_ops(
            fake_ptr,
            owner,
            ContextUnregisterOps {
                get_current: || Ok(0xdef0usize as *mut c_void),
                set_current: |ctx| {
                    if ctx as usize == 0xabc0 {
                        Err(Error::from(CUDA_ERROR_INVALID_VALUE))
                    } else {
                        Ok(())
                    }
                },
                check_current_valid: || Ok(()),
                primary_active: |_| unreachable!(),
                unregister_in_primary: |_, _| unreachable!(),
                unregister_current: |_| {
                    unreg_destroyed = true;
                    Ok(())
                },
            },
        );
        assert!(!unreg_destroyed);

        // Inactive primary context (context == 0): skips unregister without retaining/panicking.
        let mut primary_unreg = false;
        unregister_with_context_ops(
            fake_ptr,
            BounceSlotRegistration {
                context: 0,
                device: 3,
            },
            ContextUnregisterOps {
                get_current: || unreachable!(),
                set_current: |_| unreachable!(),
                check_current_valid: || unreachable!(),
                primary_active: |_| false,
                unregister_in_primary: |_, _| {
                    primary_unreg = true;
                    Ok(())
                },
                unregister_current: |_| unreachable!(),
            },
        );
        assert!(!primary_unreg);
    }

    #[test]
    fn carrier_headroom_throttle_fast_path_recovery_cgroup_peers_and_timeout() {
        let slice_256m = MAX_DMA_SLICE_BYTES;
        let default_uploader = DEFAULT_UPLOADER_RESERVE_MIB * MIB_BYTES;

        // (a) Unthrottled fast path above reserve: zero sleeps and immediate return.
        let healthy = CarrierHeadroomSnapshot {
            is_tmpfs: true,
            mem_total_bytes: 128 * GIB_BYTES,
            mem_avail_bytes: 64 * GIB_BYTES,
            total_fs_bytes: 128 * GIB_BYTES,
            avail_fs_bytes: 64 * GIB_BYTES,
            cgroup_limit_bytes: None,
            cgroup_current_bytes: 0,
            cgroup_reclaimable_file_bytes: 0,
            carrier_allocated_bytes: 4 * GIB_BYTES,
        };
        assert_eq!(
            evaluate_carrier_slice_headroom(&healthy, slice_256m, 1, default_uploader),
            CarrierThrottleDecision::AllowFastPath,
        );
        let mut sleeps = Vec::new();
        let waited = wait_for_carrier_slice_headroom_with(
            slice_256m,
            CarrierThrottlePolicy {
                peer_count: 1,
                uploader_reserve_bytes: default_uploader,
                timeout: Some(Duration::from_secs(90)),
            },
            || Some(healthy),
            |d| sleeps.push(d),
        )
        .unwrap();
        assert_eq!(waited, Duration::ZERO);
        assert!(sleeps.is_empty());

        // (b) Node MemAvailable throttle + recovery when FALLOC_FL_PUNCH_HOLE reclaims pages.
        // On a 64 GiB node (base_node_reserve = 3.2 GiB), 2.5 GiB MemAvailable is below reserve.
        // First slice when carrier_allocated_bytes (0) < progress_floor (512 MiB) is allowed via
        // progress floor; once >= 512 MiB is allocated, writes throttle until holes are punched.
        let mut low_ram = CarrierHeadroomSnapshot {
            is_tmpfs: true,
            mem_total_bytes: 64 * GIB_BYTES,
            mem_avail_bytes: 2560 * MIB_BYTES,
            total_fs_bytes: 64 * GIB_BYTES,
            avail_fs_bytes: 32 * GIB_BYTES,
            cgroup_limit_bytes: None,
            cgroup_current_bytes: 0,
            cgroup_reclaimable_file_bytes: 0,
            carrier_allocated_bytes: 0,
        };
        assert_eq!(
            evaluate_carrier_slice_headroom(&low_ram, slice_256m, 1, default_uploader),
            CarrierThrottleDecision::AllowProgressFloor,
        );
        low_ram.carrier_allocated_bytes = 512 * MIB_BYTES;
        assert_eq!(
            evaluate_carrier_slice_headroom(&low_ram, slice_256m, 1, default_uploader),
            CarrierThrottleDecision::ThrottleWait,
        );
        let mut poll_attempt = 0usize;
        let mut recovery_sleeps = Vec::new();
        let recovered_wait = wait_for_carrier_slice_headroom_with(
            slice_256m,
            CarrierThrottlePolicy {
                peer_count: 1,
                uploader_reserve_bytes: default_uploader,
                timeout: Some(Duration::from_secs(5)),
            },
            || {
                poll_attempt += 1;
                let mut s = low_ram;
                if poll_attempt >= 4 {
                    // Simulate Go uploader punching 2 GiB of carrier tmpfs holes.
                    s.mem_avail_bytes += 2 * GIB_BYTES;
                    s.carrier_allocated_bytes = 128 * MIB_BYTES;
                }
                Some(s)
            },
            |d| recovery_sleeps.push(d),
        )
        .unwrap();
        assert_eq!(recovery_sleeps.len(), 3);
        assert_eq!(recovered_wait, Duration::from_millis(60));

        // (c) Finite cgroup memory.max throttle + memory.max == "max" passthrough (including
        //     parent pod cgroup discovery via /proc/self/cgroup).
        let cg_tight = CarrierHeadroomSnapshot {
            is_tmpfs: true,
            mem_total_bytes: 512 * GIB_BYTES,
            mem_avail_bytes: 400 * GIB_BYTES,
            total_fs_bytes: 512 * GIB_BYTES,
            avail_fs_bytes: 400 * GIB_BYTES,
            cgroup_limit_bytes: Some(24 * GIB_BYTES),
            cgroup_current_bytes: 23 * GIB_BYTES, // 1 GiB avail < cgroup_reserve(1 GiB) + 256 MiB
            cgroup_reclaimable_file_bytes: 0,
            carrier_allocated_bytes: GIB_BYTES,
        };
        assert_eq!(
            evaluate_carrier_slice_headroom(&cg_tight, slice_256m, 1, default_uploader),
            CarrierThrottleDecision::ThrottleWait,
        );
        let mut cg_unlimited = cg_tight;
        cg_unlimited.cgroup_limit_bytes = None;
        assert_eq!(
            evaluate_carrier_slice_headroom(&cg_unlimited, slice_256m, 1, default_uploader),
            CarrierThrottleDecision::AllowFastPath,
        );

        let cg_tmp = std::env::temp_dir().join(format!(
            "cuinterpose-headroom-cg-{}-{}",
            std::process::id(),
            os_page_size(),
        ));
        let _ = std::fs::remove_dir_all(&cg_tmp);
        let pod_dir = cg_tmp.join("kubepods.slice/pod-123");
        let ctr_dir = pod_dir.join("cri-containerd-trainer");
        std::fs::create_dir_all(&ctr_dir).unwrap();
        std::fs::write(ctr_dir.join("memory.max"), b"max\n").unwrap();
        std::fs::write(ctr_dir.join("memory.current"), b"1073741824\n").unwrap();
        std::fs::write(pod_dir.join("memory.max"), b"25769803776\n").unwrap();
        std::fs::write(pod_dir.join("memory.current"), b"10737418240\n").unwrap();

        let root_bytes = cg_tmp.as_os_str().as_encoded_bytes();
        let proc_cg = b"0::/kubepods.slice/pod-123/cri-containerd-trainer\n";
        assert_eq!(
            read_tightest_cgroup_headroom_from_root(root_bytes, Some(proc_cg)),
            Some((24 * GIB_BYTES, 10 * GIB_BYTES)),
        );
        std::fs::write(pod_dir.join("memory.max"), b"max\n").unwrap();
        assert_eq!(
            read_tightest_cgroup_headroom_from_root(root_bytes, Some(proc_cg)),
            None,
        );
        let _ = std::fs::remove_dir_all(&cg_tmp);

        // (d) Multi-peer overshoot reserve math across 1..=64 peers (<= 16 GiB up to 16 peers).
        for peers in 1..=MAX_LOCAL_PEER_RANKS {
            for mem_gib in [32u64, 128, 384, 1024, 2048] {
                let nr = compute_carrier_node_reserve_bytes(
                    mem_gib * GIB_BYTES,
                    peers,
                    default_uploader,
                );
                let expected_overshoot =
                    (peers as u64) * (MAX_DMA_SLICE_BYTES as u64) + default_uploader;
                if peers <= 16 {
                    assert!(
                        nr <= 16 * GIB_BYTES,
                        "node_reserve={nr} exceeded 16 GiB for peers={peers} mem_gib={mem_gib}",
                    );
                }
                assert!(
                    nr <= (16 * GIB_BYTES).max(expected_overshoot),
                    "node_reserve={nr} exceeded max(16 GiB, overshoot) for peers={peers} mem_gib={mem_gib}",
                );
                assert!(nr >= expected_overshoot);
            }
        }
        assert_eq!(carrier_progress_floor_bytes(1), 512 * MIB_BYTES);
        assert_eq!(carrier_progress_floor_bytes(3), 512 * MIB_BYTES);
        assert_eq!(carrier_progress_floor_bytes(4), 256 * MIB_BYTES);
        assert_eq!(carrier_progress_floor_bytes(8), 256 * MIB_BYTES);

        // (e) Stall-timeout clean error abort (never resumes below reserve) and 0=disabled.
        assert_eq!(parse_carrier_throttle_timeout(Some("0")), None);
        assert_eq!(
            parse_carrier_throttle_timeout(None),
            Some(Duration::from_secs(90)),
        );
        let mut timeout_sleeps = Duration::ZERO;
        let stall_err = wait_for_carrier_slice_headroom_with(
            slice_256m,
            CarrierThrottlePolicy {
                peer_count: 8,
                uploader_reserve_bytes: default_uploader,
                timeout: Some(Duration::from_millis(50)),
            },
            || Some(low_ram),
            |d| timeout_sleeps += d,
        )
        .unwrap_err();
        assert_eq!(timeout_sleeps, Duration::from_millis(50));
        assert!(matches!(stall_err, Error::Io { .. }));

        // Verify timing summary includes window_mib, peers, batches, throttled_ms, and total_mib.
        let sample_timings = SidecarTransferTimings {
            window_mib: 512,
            peers: 8,
            batches: 12,
            throttled: Duration::from_millis(140),
            ..SidecarTransferTimings::default()
        };
        let line =
            sample_timings.format_summary("save", 256 * 1024 * 1024, Duration::from_millis(420));
        assert!(line.contains("total_mib=256.0"), "{line}");
        assert!(line.contains("window_mib=512"), "{line}");
        assert!(line.contains("peers=8"), "{line}");
        assert!(line.contains("batches=12"), "{line}");
        assert!(line.contains("throttled_ms=140"), "{line}");
    }

    #[test]
    fn cgroup_memory_stat_reclaimable_file_and_bounce_clamping() {
        let slice_256m = MAX_DMA_SLICE_BYTES;
        let default_uploader = DEFAULT_UPLOADER_RESERVE_MIB * MIB_BYTES;

        let cg_root = std::env::temp_dir().join(format!(
            "cuinterpose-reclaim-cg-{}-{}",
            std::process::id(),
            os_page_size(),
        ));
        let _ = std::fs::remove_dir_all(&cg_root);
        let kubepods_dir = cg_root.join("kubepods.slice/kubepods-burstable.slice");
        let pod_dir = kubepods_dir.join("kubepods-burstable-pod999.slice");
        let ctr_dir = pod_dir.join("cri-containerd-trainer.scope");
        std::fs::create_dir_all(&ctr_dir).unwrap();

        std::fs::write(kubepods_dir.join("memory.max"), b"max\n").unwrap();
        std::fs::write(pod_dir.join("memory.max"), format!("{}\n", 16 * GIB_BYTES)).unwrap();
        std::fs::write(
            pod_dir.join("memory.current"),
            format!("{}\n", 15_872 * MIB_BYTES),
        )
        .unwrap();
        std::fs::write(ctr_dir.join("memory.max"), format!("{}\n", 16 * GIB_BYTES)).unwrap();
        std::fs::write(
            ctr_dir.join("memory.current"),
            format!("{}\n", 15_872 * MIB_BYTES), // 15.5 GiB
        )
        .unwrap();

        let root_bytes = cg_root.as_os_str().as_encoded_bytes();
        let proc_cg = b"0::/kubepods.slice/kubepods-burstable.slice/kubepods-burstable-pod999.slice/cri-containerd-trainer.scope\n";

        // 1. Clean inactive_file = 10 GiB (file_dirty = 0, file_writeback = 0):
        //    effective_used = 15.5 GiB - 10 GiB = 5.5 GiB -> ~10.5 GiB available headroom, zero stall!
        let clean_stat = format!(
            "anon {}\nfile {}\nshmem 0\nfile_dirty 0\nfile_writeback 0\ninactive_anon 0\ninactive_file {}\nactive_file 0\n",
            5_632 * MIB_BYTES,
            10 * GIB_BYTES,
            10 * GIB_BYTES,
        );
        std::fs::write(pod_dir.join("memory.stat"), &clean_stat).unwrap();
        std::fs::write(ctr_dir.join("memory.stat"), &clean_stat).unwrap();

        assert_eq!(
            parse_cgroup_memory_stat_reclaimable_bytes(clean_stat.as_bytes()),
            10 * GIB_BYTES,
        );
        let lvl_clean = read_tightest_cgroup_level_from_root(root_bytes, Some(proc_cg)).unwrap();
        assert_eq!(lvl_clean.memory_max, 16 * GIB_BYTES);
        assert_eq!(lvl_clean.reclaimable_file, 10 * GIB_BYTES);
        assert_eq!(lvl_clean.effective_used(), 5_632 * MIB_BYTES);
        assert_eq!(lvl_clean.level_headroom(), 10_752 * MIB_BYTES); // 10.5 GiB
        assert_eq!(
            read_min_cgroup_available_bytes_from_root(root_bytes, Some(proc_cg)),
            Some(10_752 * MIB_BYTES),
        );

        let snap_clean = CarrierHeadroomSnapshot {
            is_tmpfs: true,
            mem_total_bytes: 64 * GIB_BYTES,
            mem_avail_bytes: 32 * GIB_BYTES,
            total_fs_bytes: 64 * GIB_BYTES,
            avail_fs_bytes: 32 * GIB_BYTES,
            cgroup_limit_bytes: Some(lvl_clean.memory_max),
            cgroup_current_bytes: lvl_clean.memory_current,
            cgroup_reclaimable_file_bytes: lvl_clean.reclaimable_file,
            carrier_allocated_bytes: GIB_BYTES,
        };
        assert_eq!(
            evaluate_carrier_slice_headroom(&snap_clean, slice_256m, 1, default_uploader),
            CarrierThrottleDecision::AllowFastPath,
        );

        // 2. 10 GiB of shmem / tmpfs (lives on inactive_anon, inactive_file = 0):
        //    reclaimable_file = 0 -> 0.5 GiB available headroom -> MUST ThrottleWait!
        let shmem_stat = format!(
            "anon {}\nfile {}\nshmem {}\nfile_dirty 0\nfile_writeback 0\ninactive_anon {}\ninactive_file 0\n",
            5_632 * MIB_BYTES,
            10 * GIB_BYTES,
            10 * GIB_BYTES,
            10 * GIB_BYTES,
        );
        std::fs::write(pod_dir.join("memory.stat"), &shmem_stat).unwrap();
        std::fs::write(ctr_dir.join("memory.stat"), &shmem_stat).unwrap();
        let lvl_shmem = read_tightest_cgroup_level_from_root(root_bytes, Some(proc_cg)).unwrap();
        assert_eq!(lvl_shmem.reclaimable_file, 0);
        assert_eq!(lvl_shmem.level_headroom(), 512 * MIB_BYTES);
        let mut snap_shmem = snap_clean;
        snap_shmem.cgroup_reclaimable_file_bytes = lvl_shmem.reclaimable_file;
        assert_eq!(
            evaluate_carrier_slice_headroom(&snap_shmem, slice_256m, 1, default_uploader),
            CarrierThrottleDecision::ThrottleWait,
        );

        // 3. 10 GiB of inactive_file where 6 GiB is file_dirty and 4 GiB is file_writeback:
        //    reclaimable_file = saturating_sub(10 GiB, 6 GiB + 4 GiB) = 0 -> MUST ThrottleWait!
        let dirty_stat = format!(
            "inactive_file {}\nfile_dirty {}\nfile_writeback {}\n",
            10 * GIB_BYTES,
            6 * GIB_BYTES,
            4 * GIB_BYTES,
        );
        std::fs::write(pod_dir.join("memory.stat"), &dirty_stat).unwrap();
        std::fs::write(ctr_dir.join("memory.stat"), &dirty_stat).unwrap();
        let lvl_dirty = read_tightest_cgroup_level_from_root(root_bytes, Some(proc_cg)).unwrap();
        assert_eq!(lvl_dirty.reclaimable_file, 0);
        assert_eq!(lvl_dirty.level_headroom(), 512 * MIB_BYTES);
        let mut snap_dirty = snap_clean;
        snap_dirty.cgroup_reclaimable_file_bytes = lvl_dirty.reclaimable_file;
        assert_eq!(
            evaluate_carrier_slice_headroom(&snap_dirty, slice_256m, 1, default_uploader),
            CarrierThrottleDecision::ThrottleWait,
        );

        // 3b. Multi-epoch re-read and mmap dataset page cache on active_file!
        //     inactive_file = 512 MiB, active_file = 9.5 GiB, file_mapped = 8 GiB (capped at 256 MiB reserve):
        //     reclaimable_file = (512 MiB + 9.5 GiB) - 256 MiB = 9_984 MiB -> AllowFastPath (never self-deadlocks)!
        let active_mmap_stat = format!(
            "inactive_file {}\nactive_file {}\nfile_mapped {}\nfile_dirty 0\nfile_writeback 0\n",
            512 * MIB_BYTES,
            9_728 * MIB_BYTES,
            8 * GIB_BYTES,
        );
        std::fs::write(pod_dir.join("memory.stat"), &active_mmap_stat).unwrap();
        std::fs::write(ctr_dir.join("memory.stat"), &active_mmap_stat).unwrap();
        let lvl_active_mmap =
            read_tightest_cgroup_level_from_root(root_bytes, Some(proc_cg)).unwrap();
        assert_eq!(lvl_active_mmap.reclaimable_file, 9_984 * MIB_BYTES);
        let mut snap_active_mmap = snap_clean;
        snap_active_mmap.cgroup_reclaimable_file_bytes = lvl_active_mmap.reclaimable_file;
        assert_eq!(
            evaluate_carrier_slice_headroom(&snap_active_mmap, slice_256m, 1, default_uploader),
            CarrierThrottleDecision::AllowFastPath,
        );

        // 4. Higher ancestor (kubepods.slice) tighter than leaf: walk picks minimum headroom across all levels.
        std::fs::write(pod_dir.join("memory.stat"), &clean_stat).unwrap();
        std::fs::write(ctr_dir.join("memory.stat"), &clean_stat).unwrap();
        std::fs::write(
            kubepods_dir.join("memory.max"),
            format!("{}\n", 20 * GIB_BYTES),
        )
        .unwrap();
        std::fs::write(
            kubepods_dir.join("memory.current"),
            format!("{}\n", 19 * GIB_BYTES),
        )
        .unwrap();
        // Missing memory.stat at kubepods_dir defaults missing counters to 0 -> 1 GiB headroom!
        assert_eq!(
            read_min_cgroup_available_bytes_from_root(root_bytes, Some(proc_cg)),
            Some(GIB_BYTES),
        );

        let _ = std::fs::remove_dir_all(&cg_root);

        // 5. Bounce-buffer window clamping under tight finite memory.max vs ample / unlimited.
        let page = 4096usize;
        let max_group = 8 * (GIB_BYTES as usize);
        // Unlimited ("max") or ample (>= 8 GiB cg_avail) preserves 2048 MiB (2 x 1024 MiB).
        assert_eq!(
            resolve_effective_sidecar_window_bytes(None, 1, None),
            2048 * 1024 * 1024,
        );
        assert_eq!(
            resolve_effective_sidecar_window_bytes(None, 1, Some(10_752 * MIB_BYTES)),
            2048 * 1024 * 1024,
        );
        assert_eq!(
            plan_sidecar_bounce_buffers(
                resolve_effective_sidecar_window_bytes(None, 1, Some(10_752 * MIB_BYTES)),
                max_group,
                page,
                true,
            ),
            (1024 * 1024 * 1024, 1024 * 1024 * 1024),
        );

        // Tight cg_avail = 4 GiB -> window clamped to 1024 MiB (2 x 512 MiB).
        let win_4g = resolve_effective_sidecar_window_bytes(None, 1, Some(4 * GIB_BYTES));
        assert_eq!(win_4g, 1024 * 1024 * 1024);
        assert_eq!(
            plan_sidecar_bounce_buffers(win_4g, max_group, page, true),
            (512 * 1024 * 1024, 512 * 1024 * 1024),
        );

        // Tight cg_avail = 2 GiB -> window clamped to 512 MiB (2 x 256 MiB).
        let win_2g = resolve_effective_sidecar_window_bytes(None, 1, Some(2 * GIB_BYTES));
        assert_eq!(win_2g, 512 * 1024 * 1024);
        assert_eq!(
            plan_sidecar_bounce_buffers(win_2g, max_group, page, true),
            (256 * 1024 * 1024, 256 * 1024 * 1024),
        );

        // Very tight 1-rank cg_avail = 512 MiB -> quarter_mib = 128 MiB (2 x 64 MiB).
        let win_512m = resolve_effective_sidecar_window_bytes(None, 1, Some(512 * MIB_BYTES));
        assert_eq!(win_512m, 128 * 1024 * 1024);
        assert_eq!(
            plan_sidecar_bounce_buffers(win_512m, max_group, page, true),
            (64 * 1024 * 1024, 64 * 1024 * 1024),
        );

        // Tighter 1-rank cg_avail = 256 MiB -> scales below 128 MiB to 64 MiB (2 x 32 MiB),
        // and cg_avail = 32 MiB clamps to 16 MiB single-slice floor.
        let win_256m = resolve_effective_sidecar_window_bytes(None, 1, Some(256 * MIB_BYTES));
        assert_eq!(win_256m, 64 * 1024 * 1024);
        assert_eq!(
            plan_sidecar_bounce_buffers(win_256m, max_group, page, true),
            (32 * 1024 * 1024, 32 * 1024 * 1024),
        );
        let win_floor = resolve_effective_sidecar_window_bytes(None, 1, Some(32 * MIB_BYTES));
        assert_eq!(win_floor, 16 * 1024 * 1024);
        assert_eq!(
            plan_sidecar_bounce_buffers(win_floor, max_group, page, true),
            (16 * 1024 * 1024, 16 * 1024 * 1024),
        );

        // Multi-rank (8 DDP ranks) sharing pod-level cgroup headroom.
        // Unlimited ("max") preserves 512 MiB per rank (4096 MiB / 8).
        assert_eq!(
            resolve_effective_sidecar_window_bytes(None, 8, None),
            512 * 1024 * 1024,
        );
        // 8 ranks sharing 2 GiB cg_avail -> per_peer_avail = 256 MiB -> 64 MiB per rank
        // (512 MiB total across 8 ranks instead of OOMing at 8 * 128 MiB or 8 * 512 MiB).
        let win_8rank_2g = resolve_effective_sidecar_window_bytes(None, 8, Some(2 * GIB_BYTES));
        assert_eq!(win_8rank_2g, 64 * 1024 * 1024);
        assert_eq!(
            plan_sidecar_bounce_buffers(win_8rank_2g, max_group, page, true),
            (32 * 1024 * 1024, 32 * 1024 * 1024),
        );
        // 8 ranks sharing 512 MiB cg_avail -> per_peer_avail = 64 MiB -> 16 MiB per rank
        // (128 MiB total across 8 ranks), and 256 MiB stays at the 16 MiB single-slice floor.
        let win_8_512m = resolve_effective_sidecar_window_bytes(None, 8, Some(512 * MIB_BYTES));
        assert_eq!(win_8_512m, 16 * 1024 * 1024);
        assert_eq!(
            resolve_effective_sidecar_window_bytes(None, 8, Some(256 * MIB_BYTES)),
            16 * 1024 * 1024,
        );
        // 8 ranks with ample 16 GiB cg_avail -> per_peer_avail = 2 GiB -> quarter = 512 MiB.
        assert_eq!(
            resolve_effective_sidecar_window_bytes(None, 8, Some(16 * GIB_BYTES)),
            512 * 1024 * 1024,
        );

        // Explicit CUINTERPOSE_SIDECAR_WINDOW_MIB user override always wins even under tight cg_avail.
        let explicit = parse_explicit_sidecar_window_override_bytes(Some("2048"));
        assert_eq!(
            resolve_effective_sidecar_window_bytes(explicit, 1, Some(GIB_BYTES)),
            2048 * 1024 * 1024,
        );
    }

    #[test]
    fn dynamic_uploader_reserve_precedence_and_atomic_update() {
        DYNAMIC_UPLOADER_RESERVE_BYTES.store(0, Ordering::Release);

        // 1. Neither env nor dynamic prepare set -> 1024 MiB fallback.
        assert_eq!(
            resolve_effective_uploader_reserve_bytes(None, 0),
            1024 * MIB_BYTES,
        );
        set_dynamic_uploader_reserve_mib(None);
        assert_eq!(DYNAMIC_UPLOADER_RESERVE_BYTES.load(Ordering::Acquire), 0);

        // 2. Dynamic prepare value overrides 1024 MiB fallback when env is unset.
        for mib in [2048u64, 3686, 20_480] {
            set_dynamic_uploader_reserve_mib(Some(mib));
            let dyn_bytes = DYNAMIC_UPLOADER_RESERVE_BYTES.load(Ordering::Acquire);
            assert_eq!(dyn_bytes, mib * MIB_BYTES);
            assert_eq!(
                resolve_effective_uploader_reserve_bytes(None, dyn_bytes),
                mib * MIB_BYTES,
            );
        }

        // 3. Explicit CUINTERPOSE_UPLOADER_RESERVE_MIB user env override wins over dynamic prepare.
        let env_ovr = parse_explicit_uploader_reserve_override_bytes(Some("1536"));
        assert_eq!(
            resolve_effective_uploader_reserve_bytes(
                env_ovr,
                DYNAMIC_UPLOADER_RESERVE_BYTES.load(Ordering::Acquire),
            ),
            1536 * MIB_BYTES,
        );

        // 4. On >= 1 TiB hosts (20480 MiB reserve + 8 peers), node_reserve scales to 22 GiB.
        assert_eq!(
            compute_carrier_node_reserve_bytes(1800 * GIB_BYTES, 8, 20_480 * MIB_BYTES),
            22 * GIB_BYTES,
        );

        DYNAMIC_UPLOADER_RESERVE_BYTES.store(0, Ordering::Release);
    }

    #[test]
    fn elastic_multi_rank_sidecar_window_scales_with_host_and_cgroup_headroom() {
        let up_20g = 20_480 * MIB_BYTES;
        let up_1g = DEFAULT_UPLOADER_RESERVE_MIB * MIB_BYTES;
        let host_h100_vram_max = Some((1843 * GIB_BYTES, 1790 * GIB_BYTES));
        let host_h100_vrmax = Some((1843 * GIB_BYTES, 906 * GIB_BYTES));

        // 1. Unconstrained 8-rank H100 hosts (both VRAM-Max and 1.45 TiB VRAM+RAM-Max)
        //    elastically scale up to full 2048 MiB per rank (16 GiB total across 8 ranks).
        assert_eq!(
            resolve_elastic_sidecar_window_bytes(None, 8, host_h100_vram_max, None, up_20g),
            2048 * 1024 * 1024,
        );
        assert_eq!(
            resolve_elastic_sidecar_window_bytes(None, 8, host_h100_vrmax, None, up_20g),
            2048 * 1024 * 1024,
        );

        // 2. Finite cgroup memory.max tiers on 8-rank Pods retain the 512 MiB/rank (4 GiB total)
        //    cap whenever net cgroup headroom <= 32 GiB, clamp down under tighter cgroups, and
        //    scale smoothly above 32 GiB net headroom up to 2048 MiB/rank:
        //    128 GiB -> 2048 MiB, 68 GiB -> 2048 MiB, 42.5 GiB (40 GiB net) -> 1024 MiB,
        //    32 GiB (29.5 GiB net <= 32 GiB) -> 512 MiB, 19.3 GiB -> 512 MiB,
        //    16 GiB -> 512 MiB, 8 GiB -> 256 MiB, 2 GiB -> 32 MiB, 512 MiB -> 16 MiB.
        let mk_cg = |max_gib: u64, avail_mib: u64| {
            let max_b = max_gib * GIB_BYTES;
            let avail_b = avail_mib * MIB_BYTES;
            Some(CgroupLevelHeadroom {
                memory_max: max_b,
                memory_current: max_b.saturating_sub(avail_b),
                reclaimable_file: 0,
            })
        };
        assert_eq!(
            resolve_elastic_sidecar_window_bytes(
                None,
                8,
                host_h100_vrmax,
                mk_cg(1730, 128 * 1024),
                up_20g,
            ),
            2048 * 1024 * 1024,
        );
        assert_eq!(
            resolve_elastic_sidecar_window_bytes(
                None,
                8,
                host_h100_vrmax,
                mk_cg(1024, 68 * 1024),
                up_20g,
            ),
            2048 * 1024 * 1024,
        );
        assert_eq!(
            resolve_elastic_sidecar_window_bytes(
                None,
                8,
                host_h100_vrmax,
                mk_cg(512, 43_520),
                up_20g,
            ),
            1024 * 1024 * 1024,
        );
        assert_eq!(
            resolve_elastic_sidecar_window_bytes(
                None,
                8,
                host_h100_vrmax,
                mk_cg(512, 32 * 1024),
                up_20g,
            ),
            512 * 1024 * 1024,
        );
        assert_eq!(
            resolve_elastic_sidecar_window_bytes(
                None,
                8,
                host_h100_vrmax,
                mk_cg(43, 19_760),
                up_20g,
            ),
            512 * 1024 * 1024,
        );
        assert_eq!(
            resolve_elastic_sidecar_window_bytes(
                None,
                8,
                host_h100_vrmax,
                mk_cg(512, 16 * 1024),
                up_20g,
            ),
            512 * 1024 * 1024,
        );
        assert_eq!(
            resolve_elastic_sidecar_window_bytes(
                None,
                8,
                host_h100_vrmax,
                mk_cg(512, 8 * 1024),
                up_20g,
            ),
            256 * 1024 * 1024,
        );
        assert_eq!(
            resolve_elastic_sidecar_window_bytes(
                None,
                8,
                host_h100_vrmax,
                mk_cg(256, 2 * 1024),
                up_20g,
            ),
            32 * 1024 * 1024,
        );
        let cg_512m = mk_cg(256, 512);
        assert_eq!(
            resolve_elastic_sidecar_window_bytes(None, 8, host_h100_vrmax, cg_512m, up_20g),
            16 * 1024 * 1024,
        );

        // 2b. 16-rank (MAX_LOCAL_PEER_RANKS) tight 24 GiB cgroup stays <= 256 MiB/rank (4 GiB total),
        //     tight 12 GiB cgroup clamps down to 192 MiB/rank, and unconstrained 16-rank host reaches 2048 MiB/rank.
        assert_eq!(
            resolve_elastic_sidecar_window_bytes(
                None,
                16,
                host_h100_vram_max,
                mk_cg(48, 24 * 1024),
                up_20g,
            ),
            256 * 1024 * 1024,
        );
        assert_eq!(
            resolve_elastic_sidecar_window_bytes(
                None,
                16,
                host_h100_vram_max,
                mk_cg(32, 12 * 1024),
                up_20g,
            ),
            192 * 1024 * 1024,
        );
        assert_eq!(
            resolve_elastic_sidecar_window_bytes(None, 16, host_h100_vram_max, None, up_20g),
            2048 * 1024 * 1024,
        );

        // 2c. Strict monotonicity across peer counts 1, 2, 4, 8, and 16 from 0 MiB to 160 GiB
        //     (including across cg_avail == cg_reserve and effective_net_avail == 32 GiB).
        for peers in [1usize, 2, 4, 8, 16] {
            let mut prev_cg = 0usize;
            let mut prev_host = 0usize;
            for avail_mib in (0u64..=160 * 1024).step_by(8) {
                let w_cg = resolve_elastic_sidecar_window_bytes(
                    None,
                    peers,
                    host_h100_vram_max,
                    mk_cg(256, avail_mib),
                    up_1g,
                );
                assert!(
                    w_cg >= prev_cg,
                    "non-monotonic cgroup window for peers={peers} at avail_mib={avail_mib}: {w_cg} < {prev_cg}",
                );
                prev_cg = w_cg;

                let w_host = resolve_elastic_sidecar_window_bytes(
                    None,
                    peers,
                    Some((256 * GIB_BYTES, avail_mib * MIB_BYTES)),
                    None,
                    up_1g,
                );
                assert!(
                    w_host >= prev_host,
                    "non-monotonic host window for peers={peers} at avail_mib={avail_mib}: {w_host} < {prev_host}",
                );
                prev_host = w_host;
            }
        }

        // 3. Low host MemAvailable (unlimited cgroup) clamps below static 512 MiB to protect node reserve.
        let low_host = Some((128 * GIB_BYTES, 10 * GIB_BYTES));
        let low_win = resolve_elastic_sidecar_window_bytes(None, 8, low_host, None, up_1g);
        assert!(
            (MIN_DMA_SLICE_BYTES..=256 * 1024 * 1024).contains(&low_win),
            "low_win={low_win}",
        );

        // 4. Fallback when /proc/meminfo is None preserves conservative peer scaling, and explicit override wins.
        assert_eq!(
            resolve_elastic_sidecar_window_bytes(None, 8, None, None, up_1g),
            512 * 1024 * 1024,
        );
        let explicit_1536 = parse_explicit_sidecar_window_override_bytes(Some("1536"));
        assert_eq!(
            resolve_elastic_sidecar_window_bytes(
                explicit_1536,
                8,
                host_h100_vrmax,
                mk_cg(256, 2 * 1024),
                up_20g,
            ),
            1536 * 1024 * 1024,
        );

        // 5. Poll interval parser clamps safely to [1ms, 250ms] and honors custom poll cadence.
        assert_eq!(
            parse_carrier_throttle_poll_interval(None),
            Duration::from_millis(DEFAULT_CARRIER_THROTTLE_POLL_MS),
        );
        assert_eq!(
            parse_carrier_throttle_poll_interval(Some("5")),
            Duration::from_millis(5),
        );
        assert_eq!(
            parse_carrier_throttle_poll_interval(Some("9999")),
            Duration::from_millis(MAX_CARRIER_THROTTLE_POLL_MS),
        );
        let snap_wait = CarrierHeadroomSnapshot {
            is_tmpfs: true,
            mem_total_bytes: 64 * GIB_BYTES,
            mem_avail_bytes: 2 * GIB_BYTES,
            total_fs_bytes: 64 * GIB_BYTES,
            avail_fs_bytes: 32 * GIB_BYTES,
            cgroup_limit_bytes: None,
            cgroup_current_bytes: 0,
            cgroup_reclaimable_file_bytes: 0,
            carrier_allocated_bytes: GIB_BYTES,
        };
        let mut custom_sleeps = Vec::new();
        let mut calls = 0usize;
        let waited = wait_for_carrier_slice_headroom_with_poll(
            MAX_DMA_SLICE_BYTES,
            CarrierThrottlePolicy {
                peer_count: 1,
                uploader_reserve_bytes: up_1g,
                timeout: Some(Duration::from_secs(2)),
            },
            Duration::from_millis(10),
            || {
                calls += 1;
                let mut s = snap_wait;
                if calls >= 3 {
                    s.mem_avail_bytes = 16 * GIB_BYTES;
                }
                Some(s)
            },
            |d| custom_sleeps.push(d),
        )
        .unwrap();
        assert_eq!(custom_sleeps, vec![Duration::from_millis(10); 2]);
        assert_eq!(waited, Duration::from_millis(20));
    }

    static PARALLEL_WRITE_TEST_LOCK: Mutex<()> = Mutex::new(());

    #[test]
    fn parallel_write_stripes_preserve_byte_exact_contents_and_monotonic_watermark() {
        use std::sync::atomic::AtomicBool;
        let _test_guard = PARALLEL_WRITE_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());

        let page_size = os_page_size();
        let stripe_bytes = page_size * 8;
        let num_stripes = 16usize;
        let total_len = stripe_bytes * num_stripes;
        let mut expected = vec![0u8; total_len];
        for (idx, byte) in expected.iter_mut().enumerate() {
            let v = ((idx * 131 + 17) & 0xff) as u8;
            *byte = if v == 0 { 0x5a } else { v };
        }
        let expected_arc = Arc::new(expected);
        let worker = SidecarIoWorker::spawn_with_options(4, punch_file_hole_raw).unwrap();

        for use_mmap in [false, true] {
            let pid = std::process::id();
            let dir = std::env::temp_dir().join(format!("cuinterpose-wpar-ok-{pid}-{use_mmap}"));
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir_all(&dir).unwrap();
            let carrier_path = dir.join("carrier.bin");
            let wm_path = dir.join("carrier.bin.wm");
            let carrier_file = std::fs::OpenOptions::new()
                .create(true)
                .truncate(true)
                .read(true)
                .write(true)
                .open(&carrier_path)
                .unwrap();
            let wm_file = std::fs::OpenOptions::new()
                .create(true)
                .truncate(true)
                .read(true)
                .write(true)
                .open(&wm_path)
                .unwrap();
            pwrite_all_at(wm_file.as_raw_fd(), &0u64.to_le_bytes(), 0, "init wm").unwrap();

            let reader_carrier = carrier_file.try_clone().unwrap();
            let reader_wm = wm_file.try_clone().unwrap();
            let reader_expected = Arc::clone(&expected_arc);
            let done = Arc::new(AtomicBool::new(false));
            let reader_done = Arc::clone(&done);

            // Simulate LiveStreamer polling carrier.bin.wm concurrently and reading [0..wm).
            let streamer = std::thread::spawn(move || {
                let mut prev_wm = 0u64;
                let mut observed_advances = 0usize;
                loop {
                    let is_done = reader_done.load(Ordering::Acquire);
                    let mut wm_buf = [0u8; 8];
                    read_exact_at_chunked(&reader_wm, &mut wm_buf, 0).unwrap();
                    let wm = u64::from_le_bytes(wm_buf);
                    assert!(wm >= prev_wm, "watermark regressed: {wm} < {prev_wm}");
                    if wm > prev_wm {
                        observed_advances += 1;
                        let wm_usize = usize::try_from(wm).unwrap();
                        let mut prefix = vec![0u8; wm_usize];
                        read_exact_at_chunked(&reader_carrier, &mut prefix, 0).unwrap();
                        assert_eq!(&prefix[..], &reader_expected[..wm_usize]);
                        prev_wm = wm;
                    }
                    if is_done {
                        break;
                    }
                    std::thread::yield_now();
                }
                (prev_wm, observed_advances)
            });

            let coordinator_tid = std::thread::current().id();
            let mut headroom_calls = 0usize;
            let throttled = write_parallel_with_slots(
                &worker.readers,
                SidecarSaveBatchTask {
                    fd: carrier_file.as_raw_fd(),
                    watermark_fd: Some(wm_file.as_raw_fd()),
                    buf_ptr: expected_arc.as_ptr() as usize,
                    len: total_len,
                    file_offset: 0,
                    page_size,
                    write_threads: 4,
                    stripe_bytes,
                    allow_tmpfs_mmap: use_mmap,
                    numa: None,
                },
                |_fd, slice_len| {
                    assert_eq!(std::thread::current().id(), coordinator_tid);
                    assert_eq!(slice_len, stripe_bytes);
                    headroom_calls += 1;
                    std::thread::sleep(Duration::from_micros(150));
                    Ok((Duration::from_millis(1), use_mmap))
                },
            )
            .unwrap();

            done.store(true, Ordering::Release);
            let (final_wm, advances) = streamer.join().unwrap();
            assert_eq!(headroom_calls, num_stripes);
            assert_eq!(throttled, Duration::from_millis(num_stripes as u64));
            assert_eq!(final_wm, total_len as u64);
            assert!(advances >= 1);

            let mut full = vec![0u8; total_len];
            read_exact_at_chunked(&carrier_file, &mut full, 0).unwrap();
            assert_eq!(&full[..], &expected_arc[..]);
            let _ = std::fs::remove_dir_all(&dir);
        }
    }

    #[test]
    fn parallel_write_mid_stripe_error_joins_all_workers_and_freezes_watermark() {
        let _test_guard = PARALLEL_WRITE_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let page_size = os_page_size();
        let stripe_bytes = page_size * 8;
        let total_len = stripe_bytes * 3;
        let src = vec![0xa5u8; total_len];

        let pid = std::process::id();
        let dir = std::env::temp_dir().join(format!("cuinterpose-wpar-err-{pid}"));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let carrier_path = dir.join("carrier-err.bin");
        let wm_path = dir.join("carrier-err.bin.wm");
        let carrier_file = std::fs::OpenOptions::new()
            .create(true)
            .truncate(true)
            .read(true)
            .write(true)
            .open(&carrier_path)
            .unwrap();
        let ro_file = std::fs::OpenOptions::new()
            .read(true)
            .open(&carrier_path)
            .unwrap();
        let wm_file = std::fs::OpenOptions::new()
            .create(true)
            .truncate(true)
            .read(true)
            .write(true)
            .open(&wm_path)
            .unwrap();
        pwrite_all_at(wm_file.as_raw_fd(), &0u64.to_le_bytes(), 0, "init wm").unwrap();

        let worker = SidecarIoWorker::spawn_with_options(4, punch_file_hole_raw).unwrap();

        // First stripe succeeds via mmap fast-path and advances watermark to stripe_bytes.
        write_parallel_with_slots(
            &worker.readers,
            SidecarSaveBatchTask {
                fd: carrier_file.as_raw_fd(),
                watermark_fd: Some(wm_file.as_raw_fd()),
                buf_ptr: src.as_ptr() as usize,
                len: stripe_bytes,
                file_offset: 0,
                page_size,
                write_threads: 4,
                stripe_bytes,
                allow_tmpfs_mmap: true,
                numa: None,
            },
            |_fd, _len| Ok((Duration::ZERO, true)),
        )
        .unwrap();

        // Second stripe on a read-only FD gracefully falls back from ftruncate/mmap to
        // pwrite64 and fails across all 4 writers (EBADF). All 4 workers must join cleanly
        // before returning Err, watermark must remain at stripe_bytes, and the worker pool
        // must remain usable afterwards.
        let err = write_parallel_with_slots(
            &worker.readers,
            SidecarSaveBatchTask {
                fd: ro_file.as_raw_fd(),
                watermark_fd: Some(wm_file.as_raw_fd()),
                buf_ptr: unsafe { src.as_ptr().add(stripe_bytes) } as usize,
                len: stripe_bytes * 2,
                file_offset: stripe_bytes as u64,
                page_size,
                write_threads: 4,
                stripe_bytes,
                allow_tmpfs_mmap: true,
                numa: None,
            },
            |_fd, _len| Ok((Duration::ZERO, true)),
        )
        .unwrap_err();
        assert!(matches!(err, Error::Io { .. }));

        let mut wm_buf = [0u8; 8];
        read_exact_at_chunked(&wm_file, &mut wm_buf, 0).unwrap();
        assert_eq!(u64::from_le_bytes(wm_buf), stripe_bytes as u64);

        // Also verify tmpfs mmap headroom gate disables MAP_SHARED on non-tmpfs, tight
        // tmpfs (< peer_stripes + safe_fs_margin), or AllowProgressFloor decisions.
        let ample_tmpfs = CarrierHeadroomSnapshot {
            is_tmpfs: true,
            mem_total_bytes: 128 * GIB_BYTES,
            mem_avail_bytes: 96 * GIB_BYTES,
            total_fs_bytes: 64 * GIB_BYTES,
            avail_fs_bytes: 48 * GIB_BYTES,
            cgroup_limit_bytes: None,
            cgroup_current_bytes: 0,
            cgroup_reclaimable_file_bytes: 0,
            carrier_allocated_bytes: 0,
        };
        assert!(can_use_tmpfs_mmap_for_stripe(
            &ample_tmpfs,
            CarrierThrottleDecision::AllowFastPath,
            256 * 1024 * 1024,
            8,
        ));
        assert!(!can_use_tmpfs_mmap_for_stripe(
            &ample_tmpfs,
            CarrierThrottleDecision::AllowProgressFloor,
            256 * 1024 * 1024,
            8,
        ));
        let tiny_tmpfs = CarrierHeadroomSnapshot {
            avail_fs_bytes: GIB_BYTES,
            total_fs_bytes: 2 * GIB_BYTES,
            ..ample_tmpfs
        };
        assert!(!can_use_tmpfs_mmap_for_stripe(
            &tiny_tmpfs,
            CarrierThrottleDecision::AllowFastPath,
            256 * 1024 * 1024,
            8,
        ));
        let disk_fs = CarrierHeadroomSnapshot {
            is_tmpfs: false,
            ..ample_tmpfs
        };
        assert!(!can_use_tmpfs_mmap_for_stripe(
            &disk_fs,
            CarrierThrottleDecision::AllowFastPath,
            256 * 1024 * 1024,
            1,
        ));

        // Subsequent write on valid FD succeeds across all 4 workers.
        write_parallel_with_slots(
            &worker.readers,
            SidecarSaveBatchTask {
                fd: carrier_file.as_raw_fd(),
                watermark_fd: Some(wm_file.as_raw_fd()),
                buf_ptr: unsafe { src.as_ptr().add(stripe_bytes) } as usize,
                len: stripe_bytes * 2,
                file_offset: stripe_bytes as u64,
                page_size,
                write_threads: 4,
                stripe_bytes,
                allow_tmpfs_mmap: false,
                numa: None,
            },
            |_fd, _len| Ok((Duration::ZERO, false)),
        )
        .unwrap();
        read_exact_at_chunked(&wm_file, &mut wm_buf, 0).unwrap();
        assert_eq!(u64::from_le_bytes(wm_buf), total_len as u64);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn dynamic_peer_count_and_nproc_per_node_precedence_and_transitions() {
        let _test_guard = PARALLEL_WRITE_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        assert_eq!(
            parse_optional_local_peer_count_from_env(|_| None::<&str>),
            None
        );
        assert_eq!(
            parse_optional_local_peer_count_from_env(|k| (k == "NPROC_PER_NODE").then_some("8")),
            Some(8)
        );
        assert_eq!(
            parse_optional_local_peer_count_from_env(|k| match k {
                "LOCAL_WORLD_SIZE" => Some("4"),
                "NPROC_PER_NODE" => Some("8"),
                _ => None,
            }),
            Some(4)
        );

        // Safety floor precedence: max(explicit, dynamic_peers) clamped to [1, 64] so a
        // misconfigured LOCAL_WORLD_SIZE=1 never under-counts active GPU peers, while
        // honoring explicit > dynamic_peers and supporting up to 64 fractional-GPU actors.
        assert_eq!(MAX_LOCAL_PEER_RANKS, 64);
        assert_eq!(MAX_SIDECAR_WRITE_STRIPE_MIB, 256);
        assert_eq!(resolve_effective_local_peer_count(None, 0), 1);
        assert_eq!(resolve_effective_local_peer_count(None, 4), 4);
        assert_eq!(resolve_effective_local_peer_count(None, 8), 8);
        assert_eq!(resolve_effective_local_peer_count(None, 64), 64);
        assert_eq!(resolve_effective_local_peer_count(None, 99), 64);
        assert_eq!(resolve_effective_local_peer_count(Some(1), 8), 8);
        assert_eq!(resolve_effective_local_peer_count(Some(2), 8), 8);
        assert_eq!(resolve_effective_local_peer_count(Some(8), 2), 8);
        assert_eq!(resolve_effective_local_peer_count(Some(32), 64), 64);
        assert_eq!(resolve_effective_local_peer_count(Some(99), 8), 64);

        // Multi-hop dynamic scaling transitions: 1 -> 4 -> 8 -> 2 -> 32 -> 64 -> reset(None -> 1).
        reset_or_set_dynamic_peer_count(None);
        assert_eq!(DYNAMIC_PEER_COUNT.load(Ordering::Acquire), 0);
        for (input, expected) in [
            (Some(4), 4usize),
            (Some(8), 8),
            (Some(2), 2),
            (Some(32), 32),
            (Some(99), 64),
        ] {
            reset_or_set_dynamic_peer_count(input);
            let dyn_p = DYNAMIC_PEER_COUNT.load(Ordering::Acquire);
            assert_eq!(dyn_p, expected);
            assert_eq!(resolve_effective_local_peer_count(None, dyn_p), expected);
        }
        reset_or_set_dynamic_peer_count(None);
        assert_eq!(DYNAMIC_PEER_COUNT.load(Ordering::Acquire), 0);

        // Sidecar writer thread and stripe parsers clamp safely within MAX_DMA_SLICE_BYTES (256 MiB).
        assert_eq!(
            parse_sidecar_write_threads(None),
            DEFAULT_SIDECAR_WRITE_THREADS
        );
        assert_eq!(
            parse_sidecar_write_threads(Some("0")),
            DEFAULT_SIDECAR_WRITE_THREADS
        );
        assert_eq!(parse_sidecar_write_threads(Some("2")), 2);
        assert_eq!(
            parse_sidecar_write_threads(Some("99")),
            MAX_SIDECAR_IO_THREADS
        );
        assert_eq!(
            parse_sidecar_write_stripe_bytes(None),
            DEFAULT_SIDECAR_WRITE_STRIPE_MIB * 1024 * 1024
        );
        assert_eq!(
            parse_sidecar_write_stripe_bytes(Some("4")),
            MIN_SIDECAR_WRITE_STRIPE_MIB * 1024 * 1024
        );
        assert_eq!(
            parse_sidecar_write_stripe_bytes(Some("128")),
            128 * 1024 * 1024
        );
        assert_eq!(
            parse_sidecar_write_stripe_bytes(Some("512")),
            MAX_SIDECAR_WRITE_STRIPE_MIB * 1024 * 1024
        );
        assert_eq!(
            parse_sidecar_write_stripe_bytes(Some("9999")),
            MAX_SIDECAR_WRITE_STRIPE_MIB * 1024 * 1024
        );
        assert_eq!(
            parse_sidecar_write_stripe_bytes(Some("9999")),
            MAX_DMA_SLICE_BYTES
        );
    }

    #[test]
    fn mmap_prefault_failure_truncates_rolls_back_and_falls_back_to_pwrite_without_sigbus() {
        let _test_guard = PARALLEL_WRITE_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let page_size = os_page_size();
        let stripe_bytes = 4 * 1024 * 1024; // 2 x 2 MiB sub-chunks across 4 workers
        let mut expected = vec![0u8; stripe_bytes * 2];
        for (idx, b) in expected.iter_mut().enumerate() {
            *b = ((idx * 73 + 19) & 0xff) as u8;
        }
        let pid = std::process::id();
        let dir = std::env::temp_dir().join(format!("cuinterpose-prefault-fb-{pid}"));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let carrier_path = dir.join("carrier.bin");
        let wm_path = dir.join("carrier.bin.wm");
        let carrier_file = std::fs::OpenOptions::new()
            .create(true)
            .truncate(true)
            .read(true)
            .write(true)
            .open(&carrier_path)
            .unwrap();
        let wm_file = std::fs::OpenOptions::new()
            .create(true)
            .truncate(true)
            .read(true)
            .write(true)
            .open(&wm_path)
            .unwrap();
        pwrite_all_at(wm_file.as_raw_fd(), &0u64.to_le_bytes(), 0, "init wm").unwrap();

        let worker = SidecarIoWorker::spawn_with_options(4, punch_file_hole_raw).unwrap();

        // Stripe 1 succeeds via MAP_SHARED + MADV_POPULATE_WRITE.
        write_parallel_with_slots(
            &worker.readers,
            SidecarSaveBatchTask {
                fd: carrier_file.as_raw_fd(),
                watermark_fd: Some(wm_file.as_raw_fd()),
                buf_ptr: expected.as_ptr() as usize,
                len: stripe_bytes,
                file_offset: 0,
                page_size,
                write_threads: 4,
                stripe_bytes,
                allow_tmpfs_mmap: true,
                numa: None,
            },
            |_fd, _len| Ok((Duration::ZERO, true)),
        )
        .unwrap();
        assert_eq!(carrier_file.metadata().unwrap().len(), stripe_bytes as u64);

        // Inject EFAULT / EINVAL on MADV_POPULATE_WRITE AND slow workers 1..=3 by 35ms:
        // (1) try_write_stripe_via_tmpfs_mmap must wait for ALL 4 workers before munmap,
        //     truncate carrier.bin back to stripe_bytes, and return None;
        // (2) write_parallel_with_slots must seamlessly fall back to WriteSlice (pwrite64),
        //     join all 4 workers again (total 8 worker completions), and preserve exact bytes!
        for errno_code in [libc::EFAULT as u32, libc::EINVAL as u32] {
            carrier_file.set_len(stripe_bytes as u64).unwrap();
            pwrite_all_at(
                wm_file.as_raw_fd(),
                &(stripe_bytes as u64).to_le_bytes(),
                0,
                "reset wm",
            )
            .unwrap();
            TEST_WORKER_JOIN_COUNTER.store(0, Ordering::Release);
            TEST_SLOW_NONZERO_WORKERS_MS.store(35, Ordering::Release);
            TEST_FORCE_MADVISE_ERRNO.store(errno_code, Ordering::Release);

            let mmap_direct = try_write_stripe_via_tmpfs_mmap(
                &worker.readers,
                SidecarSaveBatchTask {
                    fd: carrier_file.as_raw_fd(),
                    watermark_fd: Some(wm_file.as_raw_fd()),
                    buf_ptr: unsafe { expected.as_ptr().add(stripe_bytes) } as usize,
                    len: stripe_bytes,
                    file_offset: stripe_bytes as u64,
                    page_size,
                    write_threads: 4,
                    stripe_bytes,
                    allow_tmpfs_mmap: true,
                    numa: None,
                },
                SidecarStripeWindow {
                    buf_ptr: unsafe { expected.as_ptr().add(stripe_bytes) } as usize,
                    file_off: stripe_bytes as u64,
                    len: stripe_bytes,
                    end_off: (stripe_bytes * 2) as u64,
                },
                4,
            );
            assert!(
                mmap_direct.is_none(),
                "expected None fallback for errno {errno_code}"
            );
            assert_eq!(
                TEST_WORKER_JOIN_COUNTER.load(Ordering::Acquire),
                4,
                "wait_worker_slots must join all 4 CopyMmap workers before munmap/return",
            );
            assert_eq!(
                carrier_file.metadata().unwrap().len(),
                stripe_bytes as u64,
                "failed CopyMmap prefault must ftruncate carrier back to map_off",
            );

            TEST_WORKER_JOIN_COUNTER.store(0, Ordering::Release);
            write_parallel_with_slots(
                &worker.readers,
                SidecarSaveBatchTask {
                    fd: carrier_file.as_raw_fd(),
                    watermark_fd: Some(wm_file.as_raw_fd()),
                    buf_ptr: unsafe { expected.as_ptr().add(stripe_bytes) } as usize,
                    len: stripe_bytes,
                    file_offset: stripe_bytes as u64,
                    page_size,
                    write_threads: 4,
                    stripe_bytes,
                    allow_tmpfs_mmap: true,
                    numa: None,
                },
                |_fd, _len| Ok((Duration::ZERO, true)),
            )
            .unwrap();
            assert_eq!(
                TEST_WORKER_JOIN_COUNTER.load(Ordering::Acquire),
                8,
                "4 CopyMmap + 4 WriteSlice workers must all join before completion",
            );
            TEST_FORCE_MADVISE_ERRNO.store(0, Ordering::Release);
            TEST_SLOW_NONZERO_WORKERS_MS.store(0, Ordering::Release);

            let mut actual = vec![0u8; stripe_bytes * 2];
            read_exact_at_chunked(&carrier_file, &mut actual, 0).unwrap();
            assert_eq!(actual, expected);
        }

        // Also prove WriteSlice worker-error path joins all 4 workers before returning Err!
        let ro_file = std::fs::OpenOptions::new()
            .read(true)
            .open(&carrier_path)
            .unwrap();
        TEST_WORKER_JOIN_COUNTER.store(0, Ordering::Release);
        TEST_SLOW_NONZERO_WORKERS_MS.store(35, Ordering::Release);
        let ws_err = write_parallel_with_slots(
            &worker.readers,
            SidecarSaveBatchTask {
                fd: ro_file.as_raw_fd(),
                watermark_fd: Some(wm_file.as_raw_fd()),
                buf_ptr: expected.as_ptr() as usize,
                len: stripe_bytes,
                file_offset: 0,
                page_size,
                write_threads: 4,
                stripe_bytes,
                allow_tmpfs_mmap: false,
                numa: None,
            },
            |_fd, _len| Ok((Duration::ZERO, false)),
        );
        let joined_ws = TEST_WORKER_JOIN_COUNTER.load(Ordering::Acquire);
        TEST_SLOW_NONZERO_WORKERS_MS.store(0, Ordering::Release);
        assert!(ws_err.is_err());
        assert_eq!(
            joined_ws, 4,
            "wait_worker_slots must join all 4 WriteSlice workers before returning first error",
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn real_overfull_small_tmpfs_mmap_prefault_avoids_sigbus_and_returns_clean_enospc() {
        use std::ffi::CString;

        let pid = unsafe { libc::fork() };
        assert!(pid >= 0, "fork failed");
        if pid == 0 {
            let uid = unsafe { libc::getuid() };
            let gid = unsafe { libc::getgid() };
            if unsafe { libc::unshare(libc::CLONE_NEWUSER | libc::CLONE_NEWNS) } != 0 {
                // Skip gracefully if unprivileged user+mount namespaces are disabled on host.
                unsafe { libc::_exit(0) };
            }
            let _ = std::fs::write("/proc/self/setgroups", b"deny\n");
            let _ = std::fs::write("/proc/self/uid_map", format!("0 {uid} 1\n"));
            let _ = std::fs::write("/proc/self/gid_map", format!("0 {gid} 1\n"));

            let mnt_dir = std::env::temp_dir()
                .join(format!("cuinterpose-small-tmpfs-{}", unsafe {
                    libc::getpid()
                }));
            let _ = std::fs::create_dir_all(&mnt_dir);
            let c_target = CString::new(mnt_dir.to_str().unwrap()).unwrap();
            let c_fstype = CString::new("tmpfs").unwrap();

            for opts_str in ["size=16m", "size=16m,huge=always"] {
                let c_opts = CString::new(opts_str).unwrap();
                if unsafe {
                    libc::mount(
                        c_fstype.as_ptr(),
                        c_target.as_ptr(),
                        c_fstype.as_ptr(),
                        0,
                        c_opts.as_ptr().cast(),
                    )
                } != 0
                {
                    continue;
                }

                // Fill 12 MiB on the 16 MiB tmpfs, then attempt an 8 MiB MAP_SHARED stripe:
                // MADV_POPULATE_WRITE fails cleanly with EFAULT (0 SIGBUS!), rolls back
                // ftruncate(0), and falls back to WriteSlice -> clean Err(ENOSPC)!
                let filler_path = mnt_dir.join("filler.bin");
                std::fs::write(&filler_path, vec![0xaa; 12 * 1024 * 1024]).unwrap();

                let carrier_path = mnt_dir.join("carrier.bin");
                let wm_path = mnt_dir.join("carrier.bin.wm");
                let carrier_file = std::fs::OpenOptions::new()
                    .create(true)
                    .truncate(true)
                    .read(true)
                    .write(true)
                    .open(&carrier_path)
                    .unwrap();
                let wm_file = std::fs::OpenOptions::new()
                    .create(true)
                    .truncate(true)
                    .read(true)
                    .write(true)
                    .open(&wm_path)
                    .unwrap();
                pwrite_all_at(wm_file.as_raw_fd(), &0u64.to_le_bytes(), 0, "init wm").unwrap();

                let stripe_bytes = 8 * 1024 * 1024;
                let src = vec![0x5cu8; stripe_bytes];
                let worker = SidecarIoWorker::spawn_with_options(4, punch_file_hole_raw).unwrap();
                let res = write_parallel_with_slots(
                    &worker.readers,
                    SidecarSaveBatchTask {
                        fd: carrier_file.as_raw_fd(),
                        watermark_fd: Some(wm_file.as_raw_fd()),
                        buf_ptr: src.as_ptr() as usize,
                        len: stripe_bytes,
                        file_offset: 0,
                        page_size: os_page_size(),
                        write_threads: 4,
                        stripe_bytes,
                        allow_tmpfs_mmap: true,
                        numa: None,
                    },
                    |_fd, _len| Ok((Duration::ZERO, true)),
                );
                let ok = match res {
                    Err(Error::Io { source, .. }) => source.raw_os_error() == Some(libc::ENOSPC),
                    _ => false,
                };
                let mut wm_buf = [0u8; 8];
                read_exact_at_chunked(&wm_file, &mut wm_buf, 0).unwrap();
                let wm_zero = u64::from_le_bytes(wm_buf) == 0;
                drop(worker);
                drop(carrier_file);
                drop(wm_file);
                unsafe { libc::umount2(c_target.as_ptr(), libc::MNT_DETACH) };
                if !ok || !wm_zero {
                    unsafe { libc::_exit(9) };
                }
            }
            let _ = std::fs::remove_dir_all(&mnt_dir);
            unsafe { libc::_exit(0) };
        }
        let mut status: libc::c_int = 0;
        let waited = unsafe { libc::waitpid(pid, &mut status, 0) };
        assert_eq!(waited, pid);
        assert!(
            libc::WIFEXITED(status) && libc::WEXITSTATUS(status) == 0,
            "child died or failed (status={status:#x}, sig={})",
            if libc::WIFSIGNALED(status) {
                libc::WTERMSIG(status)
            } else {
                0
            }
        );
    }
}
