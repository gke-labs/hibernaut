// SPDX-FileCopyrightText: Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

//! Best-effort GPU-local CPU affinity (`sched_setaffinity`) and NUMA memory policy
//! (`set_mempolicy(MPOL_PREFERRED)`) helpers for host bounce-buffer page faults and
//! sidecar file I/O workers. All hotpath operations avoid heap allocation so they remain
//! safe while application threads are stopped under `PTRACE_SEIZE`.

use std::ffi::c_char;
use std::sync::OnceLock;

const DEFAULT_SYSFS_PCI_DEVICES_DIR: &[u8] = b"/sys/bus/pci/devices";
const MPOL_DEFAULT: libc::c_int = 0;
const MPOL_PREFERRED: libc::c_int = 1;
const MAX_NUMA_NODES: usize = 1024;
const BITS_PER_ULONG: usize = std::mem::size_of::<libc::c_ulong>() * 8;
const NODEMASK_WORDS: usize = MAX_NUMA_NODES / BITS_PER_ULONG;

pub(crate) fn parse_bool_flag(raw: Option<&str>, default: bool) -> bool {
    let Some(trimmed) = raw.map(str::trim).filter(|val| !val.is_empty()) else {
        return default;
    };
    if trimmed.eq_ignore_ascii_case("0")
        || trimmed.eq_ignore_ascii_case("false")
        || trimmed.eq_ignore_ascii_case("no")
        || trimmed.eq_ignore_ascii_case("off")
    {
        return false;
    }
    if trimmed.eq_ignore_ascii_case("1")
        || trimmed.eq_ignore_ascii_case("true")
        || trimmed.eq_ignore_ascii_case("yes")
        || trimmed.eq_ignore_ascii_case("on")
    {
        return true;
    }
    default
}

pub(crate) fn numa_bind_enabled() -> bool {
    static ENABLED: OnceLock<bool> = OnceLock::new();
    *ENABLED.get_or_init(|| {
        let raw = std::env::var("CUINTERPOSE_NUMA_BIND").ok();
        parse_bool_flag(raw.as_deref(), true)
    })
}

/// Resolved GPU-local CPU affinity mask (already intersected with the caller's allowed
/// cpuset) and NUMA node index passed to sidecar I/O worker threads.
#[derive(Clone, Copy)]
pub(crate) struct NumaTarget {
    pub(crate) cpuset: libc::cpu_set_t,
    pub(crate) numa_node: usize,
}

/// RAII guard that restores the calling thread's original CPU affinity mask and resets
/// its thread memory policy to `MPOL_DEFAULT` on drop.
pub(crate) struct NumaBindGuard {
    saved_cpuset: libc::cpu_set_t,
    restore_mempolicy: bool,
}

impl Drop for NumaBindGuard {
    fn drop(&mut self) {
        let _ = unsafe {
            libc::sched_setaffinity(
                0,
                std::mem::size_of::<libc::cpu_set_t>(),
                &self.saved_cpuset,
            )
        };
        if self.restore_mempolicy {
            apply_mempolicy_default_best_effort();
        }
    }
}

fn zero_cpuset() -> libc::cpu_set_t {
    // SAFETY: `cpu_set_t` is a plain bitmask struct; `CPU_ZERO` initializes all bits.
    let mut set: libc::cpu_set_t = unsafe { std::mem::zeroed() };
    unsafe { libc::CPU_ZERO(&mut set) };
    set
}

pub(crate) fn current_thread_cpuset() -> Option<libc::cpu_set_t> {
    let mut set = zero_cpuset();
    let rc =
        unsafe { libc::sched_getaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &mut set) };
    (rc == 0).then_some(set)
}

/// Parse a Linux sysfs `cpulist` string (such as `"0-47,96-143\n"` or `"0-15:2"`) into a
/// `libc::cpu_set_t` without heap allocation. Returns `None` if no valid CPU in
/// `0..CPU_SETSIZE` is present or syntax is malformed.
pub(crate) fn parse_cpulist(raw: &str) -> Option<libc::cpu_set_t> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    let max_cpus = libc::CPU_SETSIZE as usize;
    let mut set = zero_cpuset();
    let mut any = false;

    for token in trimmed.split(',') {
        let token = token.trim();
        if token.is_empty() {
            return None;
        }
        let (range_part, stride) = match token.split_once(':') {
            Some((lhs, rhs)) => {
                let step = rhs.parse::<usize>().ok().filter(|&s| s > 0)?;
                (lhs, step)
            }
            None => (token, 1usize),
        };
        let (start, end) = match range_part.split_once('-') {
            Some((lo, hi)) => {
                let s = lo.parse::<usize>().ok()?;
                let e = hi.parse::<usize>().ok()?;
                if e < s {
                    return None;
                }
                (s, e)
            }
            None => {
                let cpu = range_part.parse::<usize>().ok()?;
                (cpu, cpu)
            }
        };
        let mut cpu = start;
        while cpu <= end {
            if cpu < max_cpus {
                unsafe { libc::CPU_SET(cpu, &mut set) };
                any = true;
            }
            match cpu.checked_add(stride) {
                Some(next) => cpu = next,
                None => break,
            }
        }
    }
    any.then_some(set)
}

/// Parse a Linux sysfs `numa_node` string. Returns `None` for `-1`, negative values,
/// out-of-range node IDs, or malformed contents.
pub(crate) fn parse_numa_node(raw: &str) -> Option<usize> {
    let node = raw.trim().parse::<i32>().ok()?;
    if node < 0 {
        return None;
    }
    let idx = node as usize;
    (idx < MAX_NUMA_NODES).then_some(idx)
}

/// Intersect two `cpu_set_t` masks and return `(intersection, set_bit_count)`.
pub(crate) fn intersect_cpusets(
    lhs: &libc::cpu_set_t,
    rhs: &libc::cpu_set_t,
) -> (libc::cpu_set_t, usize) {
    let max_cpus = libc::CPU_SETSIZE as usize;
    let mut out = zero_cpuset();
    let mut count = 0usize;
    for cpu in 0..max_cpus {
        let in_lhs = unsafe { libc::CPU_ISSET(cpu, lhs) };
        let in_rhs = unsafe { libc::CPU_ISSET(cpu, rhs) };
        if in_lhs && in_rhs {
            unsafe { libc::CPU_SET(cpu, &mut out) };
            count += 1;
        }
    }
    (out, count)
}

/// Normalize a CUDA `cuDeviceGetPCIBusId` byte slice (for example `"00000000:8F:00.0"`
/// or `"0000:8F:00.0"`) into up to two candidate lowercase sysfs PCI BDF directory names:
/// `[0]` is the exact lowercase BDF, and `[1]` trims a leading `"0000"` from an 8-hex-digit
/// domain so standard 16-bit Linux sysfs entries (`"0000:8f:00.0"`) match cleanly.
fn normalize_pci_bdf_candidates(raw: &[u8]) -> ([([u8; 32], usize); 2], usize) {
    let nul_pos = raw.iter().position(|&b| b == 0).unwrap_or(raw.len());
    let mut slice = &raw[..nul_pos];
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
    let mut candidates = [([0u8; 32], 0usize); 2];
    if slice.is_empty() || slice.len() > 31 || slice.contains(&b'/') {
        return (candidates, 0);
    }
    let mut lower = [0u8; 32];
    for (dst, &src) in lower.iter_mut().zip(slice.iter()) {
        *dst = src.to_ascii_lowercase();
    }
    let len = slice.len();
    candidates[0] = (lower, len);
    let mut count = 1usize;

    if let Some(colon) = lower[..len].iter().position(|&b| b == b':')
        && colon == 8
        && &lower[..4] == b"0000"
    {
        let mut short = [0u8; 32];
        let short_len = len - 4;
        short[..short_len].copy_from_slice(&lower[4..len]);
        candidates[1] = (short, short_len);
        count = 2;
    }
    (candidates, count)
}

fn read_small_sysfs_file(
    sysfs_pci_root: &[u8],
    bdf: &[u8],
    leaf: &[u8],
    out: &mut [u8; 256],
) -> Option<usize> {
    let needed = sysfs_pci_root
        .len()
        .checked_add(1)?
        .checked_add(bdf.len())?
        .checked_add(1)?
        .checked_add(leaf.len())?
        .checked_add(1)?;
    let mut path_buf = [0u8; 256];
    if needed > path_buf.len() {
        return None;
    }
    let mut pos = 0usize;
    path_buf[pos..pos + sysfs_pci_root.len()].copy_from_slice(sysfs_pci_root);
    pos += sysfs_pci_root.len();
    if !sysfs_pci_root.ends_with(b"/") {
        path_buf[pos] = b'/';
        pos += 1;
    }
    path_buf[pos..pos + bdf.len()].copy_from_slice(bdf);
    pos += bdf.len();
    path_buf[pos] = b'/';
    pos += 1;
    path_buf[pos..pos + leaf.len()].copy_from_slice(leaf);
    pos += leaf.len();
    path_buf[pos] = 0;

    let fd = unsafe {
        libc::open(
            path_buf.as_ptr().cast::<c_char>(),
            libc::O_RDONLY | libc::O_CLOEXEC,
        )
    };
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

fn resolve_target_from_sysfs_bytes(
    sysfs_pci_root: &[u8],
    raw_pci_bus_id: &[u8],
    allowed_cpuset: &libc::cpu_set_t,
) -> Option<NumaTarget> {
    let (candidates, candidate_count) = normalize_pci_bdf_candidates(raw_pci_bus_id);
    for &(ref bdf_buf, bdf_len) in &candidates[..candidate_count] {
        let bdf = &bdf_buf[..bdf_len];
        let mut node_buf = [0u8; 256];
        let Some(node_bytes) =
            read_small_sysfs_file(sysfs_pci_root, bdf, b"numa_node", &mut node_buf)
        else {
            continue;
        };
        let Ok(node_str) = std::str::from_utf8(&node_buf[..node_bytes]) else {
            return None;
        };
        let numa_node = parse_numa_node(node_str)?;

        let mut cpu_buf = [0u8; 256];
        let cpu_bytes = read_small_sysfs_file(sysfs_pci_root, bdf, b"local_cpulist", &mut cpu_buf)?;
        let cpu_str = std::str::from_utf8(&cpu_buf[..cpu_bytes]).ok()?;
        let local_cpuset = parse_cpulist(cpu_str)?;
        let (intersected, count) = intersect_cpusets(&local_cpuset, allowed_cpuset);
        if count == 0 {
            return None;
        }
        return Some(NumaTarget {
            cpuset: intersected,
            numa_node,
        });
    }
    None
}

#[cfg(test)]
pub(crate) fn resolve_target_from_sysfs_dir(
    sysfs_pci_root: &std::path::Path,
    pci_bus_id: &str,
    allowed_cpuset: &libc::cpu_set_t,
) -> Option<NumaTarget> {
    use std::os::unix::ffi::OsStrExt;
    resolve_target_from_sysfs_bytes(
        sysfs_pci_root.as_os_str().as_bytes(),
        pci_bus_id.as_bytes(),
        allowed_cpuset,
    )
}

fn apply_mempolicy_preferred_best_effort(numa_node: usize) {
    if numa_node >= MAX_NUMA_NODES {
        return;
    }
    let mut nodemask = [0 as libc::c_ulong; NODEMASK_WORDS];
    nodemask[numa_node / BITS_PER_ULONG] |= (1 as libc::c_ulong) << (numa_node % BITS_PER_ULONG);
    // Best-effort: containerd RuntimeDefault seccomp blocks set_mempolicy without
    // CAP_SYS_NICE, returning EPERM/ENOSYS. Ignore all errors and keep CPU affinity.
    let _ = unsafe {
        libc::syscall(
            libc::SYS_set_mempolicy,
            MPOL_PREFERRED,
            nodemask.as_ptr(),
            MAX_NUMA_NODES as libc::c_ulong,
        )
    };
}

fn apply_mempolicy_default_best_effort() {
    let _ = unsafe {
        libc::syscall(
            libc::SYS_set_mempolicy,
            MPOL_DEFAULT,
            std::ptr::null::<libc::c_ulong>(),
            0 as libc::c_ulong,
        )
    };
}

/// Apply `target` to the calling thread (`sched_setaffinity` + best-effort
/// `set_mempolicy(MPOL_PREFERRED)`) and return an RAII guard that restores the previous
/// thread affinity and `MPOL_DEFAULT` on drop.
pub(crate) fn bind_current_thread_to_target(target: NumaTarget) -> Option<NumaBindGuard> {
    let saved_cpuset = current_thread_cpuset()?;
    let (effective, count) = intersect_cpusets(&target.cpuset, &saved_cpuset);
    if count == 0 {
        return None;
    }
    let rc =
        unsafe { libc::sched_setaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &effective) };
    if rc != 0 {
        return None;
    }
    apply_mempolicy_preferred_best_effort(target.numa_node);
    Some(NumaBindGuard {
        saved_cpuset,
        restore_mempolicy: true,
    })
}

/// Resolve the GPU-local `NumaTarget` for `device` via `cuDeviceGetPCIBusId` and sysfs
/// without modifying thread affinity or memory policy. Returns `None` when
/// `CUINTERPOSE_NUMA_BIND` is disabled, `device < 0`, or sysfs topology cannot be
/// intersected with the caller's allowed cpuset.
pub(crate) fn resolve_target_for_cuda_device(device: i32) -> Option<NumaTarget> {
    if !numa_bind_enabled() || device < 0 {
        return None;
    }
    let mut raw_bdf = [0 as c_char; 32];
    if unsafe {
        crate::driver::cuDeviceGetPCIBusId(raw_bdf.as_mut_ptr(), raw_bdf.len() as i32, device)
    }
    .is_err()
    {
        return None;
    }
    let raw_bytes: &[u8] =
        unsafe { std::slice::from_raw_parts(raw_bdf.as_ptr().cast::<u8>(), raw_bdf.len()) };
    let allowed = current_thread_cpuset()?;
    resolve_target_from_sysfs_bytes(DEFAULT_SYSFS_PCI_DEVICES_DIR, raw_bytes, &allowed)
}

/// Return the resolved NUMA node index for `device` when NUMA binding is enabled and
/// sysfs topology resolves cleanly, used to group sidecar transfers per socket.
pub(crate) fn numa_node_for_device_opt(device: i32) -> Option<usize> {
    resolve_target_for_cuda_device(device).map(|target| target.numa_node)
}

/// Resolve the GPU-local NUMA topology for `device` via `cuDeviceGetPCIBusId` and sysfs,
/// bind the calling thread if `CUINTERPOSE_NUMA_BIND` is enabled, and return both the
/// active `NumaBindGuard` and the `NumaTarget` for sidecar I/O worker threads.
pub(crate) fn bind_for_cuda_device(device: i32) -> (Option<NumaBindGuard>, Option<NumaTarget>) {
    let Some(target) = resolve_target_for_cuda_device(device) else {
        return (None, None);
    };
    let guard = bind_current_thread_to_target(target);
    if guard.is_none() {
        return (None, None);
    }
    (guard, Some(target))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cpuset_to_vec(set: &libc::cpu_set_t) -> Vec<usize> {
        let mut out = Vec::new();
        for cpu in 0..(libc::CPU_SETSIZE as usize) {
            if unsafe { libc::CPU_ISSET(cpu, set) } {
                out.push(cpu);
            }
        }
        out
    }

    fn cpuset_from_slice(cpus: &[usize]) -> libc::cpu_set_t {
        let mut set = zero_cpuset();
        for &cpu in cpus {
            unsafe { libc::CPU_SET(cpu, &mut set) };
        }
        set
    }

    #[test]
    fn cpulist_and_numa_node_parsers_handle_ranges_strides_and_sentinels() {
        let parsed = parse_cpulist("0-3, 8, 12-16:2\n").unwrap();
        assert_eq!(cpuset_to_vec(&parsed), vec![0, 1, 2, 3, 8, 12, 14, 16]);

        assert!(parse_cpulist("").is_none());
        assert!(parse_cpulist("  \n").is_none());
        assert!(parse_cpulist("7-3").is_none());
        assert!(parse_cpulist("0-4:0").is_none());
        assert!(parse_cpulist("abc").is_none());

        assert_eq!(parse_numa_node("0\n"), Some(0));
        assert_eq!(parse_numa_node(" 1 "), Some(1));
        assert_eq!(parse_numa_node("-1\n"), None);
        assert_eq!(parse_numa_node("2048"), None);
        assert_eq!(parse_numa_node(""), None);
    }

    #[test]
    fn cpuset_intersection_and_sysfs_resolution_respect_kubelet_allowed_mask() {
        let dir = std::env::temp_dir().join(format!(
            "cuinterpose-numa-sysfs-test-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let gpu0_dir = dir.join("0000:8f:00.0");
        let gpu_neg_dir = dir.join("0000:10:00.0");
        std::fs::create_dir_all(&gpu0_dir).unwrap();
        std::fs::create_dir_all(&gpu_neg_dir).unwrap();

        std::fs::write(gpu0_dir.join("numa_node"), "1\n").unwrap();
        std::fs::write(gpu0_dir.join("local_cpulist"), "48-95,144-191\n").unwrap();

        std::fs::write(gpu_neg_dir.join("numa_node"), "-1\n").unwrap();
        std::fs::write(gpu_neg_dir.join("local_cpulist"), "0-191\n").unwrap();

        // Kubelet static CPU Manager allowed cpuset overlaps [48..52) and [0..4).
        let kubelet_allowed = cpuset_from_slice(&[0, 1, 2, 3, 48, 49, 50, 51]);
        // Verify 8-digit uppercase CUDA PCI Bus ID normalizes to 4-digit lowercase sysfs entry.
        let target =
            resolve_target_from_sysfs_dir(&dir, "00000000:8F:00.0", &kubelet_allowed).unwrap();
        assert_eq!(target.numa_node, 1);
        assert_eq!(cpuset_to_vec(&target.cpuset), vec![48, 49, 50, 51]);

        // Disjoint kubelet cpuset must no-op rather than violate static CPU Manager pinning.
        let disjoint_allowed = cpuset_from_slice(&[0, 1, 2, 3]);
        assert!(resolve_target_from_sysfs_dir(&dir, "0000:8F:00.0", &disjoint_allowed).is_none());

        // numa_node == -1 or missing BDF must cleanly no-op.
        assert!(resolve_target_from_sysfs_dir(&dir, "0000:10:00.0", &kubelet_allowed).is_none());
        assert!(resolve_target_from_sysfs_dir(&dir, "0000:ff:00.0", &kubelet_allowed).is_none());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn raii_guard_applies_subset_affinity_and_restores_original_mask_on_drop() {
        // Run on a dedicated test thread so we never perturb sibling parallel unit tests.
        std::thread::spawn(|| {
            let orig = current_thread_cpuset().unwrap();
            let orig_cpus = cpuset_to_vec(&orig);
            assert!(!orig_cpus.is_empty());

            let single_cpu = cpuset_from_slice(&[orig_cpus[0]]);
            let target = NumaTarget {
                cpuset: single_cpu,
                numa_node: 0,
            };
            {
                let guard = bind_current_thread_to_target(target)
                    .expect("binding to an allowed CPU must succeed");
                let bound = current_thread_cpuset().unwrap();
                assert_eq!(cpuset_to_vec(&bound), vec![orig_cpus[0]]);
                drop(guard);
            }
            let restored = current_thread_cpuset().unwrap();
            assert_eq!(cpuset_to_vec(&restored), orig_cpus);
        })
        .join()
        .unwrap();
    }

    #[test]
    fn bool_flag_parser_handles_truthy_falsy_and_defaults() {
        assert!(parse_bool_flag(None, true));
        assert!(!parse_bool_flag(None, false));
        assert!(parse_bool_flag(Some(""), true));
        for falsy in ["0", "false", "FALSE", "no", "No", "off", "OFF", " 0 "] {
            assert!(
                !parse_bool_flag(Some(falsy), true),
                "expected false for {falsy}"
            );
        }
        for truthy in ["1", "true", "TRUE", "yes", "Yes", "on", "ON", " 1 "] {
            assert!(
                parse_bool_flag(Some(truthy), false),
                "expected true for {truthy}"
            );
        }
        assert!(parse_bool_flag(Some("unexpected"), true));
        assert!(!parse_bool_flag(Some("unexpected"), false));
    }
}
