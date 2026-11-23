// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES.
// Modifications Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

//! Validate participants, coordinate CUDA lifecycle phases, and publish state.

mod state;
#[cfg(test)]
mod test_records;
mod topology;

use anyhow::{Context, Result, bail, ensure};
use clap::Parser;
use cuinterpose_protocol::{
    self as protocol, AllocationOwner, Manifest, NamespacePid, Operation, Record, Reply, Request,
    Response,
};
use rustix::fs::{AtFlags, FileType, Mode, OFlags};
use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::os::fd::{AsFd, AsRawFd, BorrowedFd, OwnedFd};
use std::os::unix::fs::FileExt;
use std::os::unix::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};
use topology::AllocationSummary;

#[derive(Parser)]
struct Arguments {
    #[arg(long, group = "action")]
    inspect: bool,
    #[arg(long, group = "action")]
    pause_hooks: bool,
    #[arg(long, group = "action")]
    resume_hooks: bool,
    #[arg(long, group = "action")]
    prepare: bool,
    #[arg(long, group = "action")]
    restore: bool,
    #[arg(
        long,
        required_unless_present_any = ["inspect", "pause_hooks", "resume_hooks"],
        conflicts_with_all = ["inspect", "pause_hooks", "resume_hooks"]
    )]
    checkpoint_dir: Option<PathBuf>,
    #[arg(long)]
    socket_dir: String,
    #[arg(long = "process", required = true, action = clap::ArgAction::Append,
          value_parser = clap::value_parser!(u32).range(1..))]
    processes: Vec<NamespacePid>,
    #[arg(long, conflicts_with_all = ["inspect", "pause_hooks", "resume_hooks", "prepare"])]
    keep_sidecar: bool,
    #[arg(
        long,
        conflicts_with_all = ["inspect", "pause_hooks", "resume_hooks", "restore"],
        value_parser = clap::value_parser!(u64).range(1..)
    )]
    uploader_reserve_mib: Option<u64>,
}

#[derive(Clone, Copy)]
enum SidecarMode<'a> {
    None,
    Prepare {
        checkpoint_dir: &'a Path,
        uploader_reserve_mib: Option<u64>,
    },
    Restore {
        checkpoint_dir: &'a Path,
        punch_holes: bool,
    },
}

fn resolve_prepare_uploader_reserve_mib(cli_val: Option<u64>) -> Option<u64> {
    if let Some(v) = cli_val.filter(|&v| v > 0) {
        return Some(v);
    }
    std::env::var("SNAPSHOT_UPLOADER_RESERVE_MIB")
        .ok()
        .and_then(|s| s.trim().parse::<u64>().ok())
        .filter(|&v| v > 0)
}

fn sidecar_carrier_path(checkpoint_dir: &Path, nspid: NamespacePid) -> PathBuf {
    checkpoint_dir
        .join("carriers")
        .join(format!("cuinterpose-carrier-{nspid}.bin"))
}

fn sidecar_watermark_path(checkpoint_dir: &Path, nspid: NamespacePid) -> PathBuf {
    checkpoint_dir
        .join("carriers")
        .join(format!("cuinterpose-carrier-{nspid}.bin.wm"))
}

fn open_nofollow(path: &Path, flags: OFlags, mode: Mode) -> std::io::Result<std::fs::File> {
    rustix::fs::open(path, flags | OFlags::NOFOLLOW | OFlags::CLOEXEC, mode)
        .map(std::fs::File::from)
        .map_err(std::io::Error::from)
}

fn validate_carrier_metadata(meta: &std::fs::Metadata, expected_bytes: Option<u64>) -> Result<()> {
    ensure!(
        meta.file_type().is_file(),
        "sidecar carrier is not a regular file"
    );
    ensure!(
        meta.len() <= protocol::MAX_CARRIER_BYTES,
        "sidecar carrier length {} exceeds maximum {} bytes",
        meta.len(),
        protocol::MAX_CARRIER_BYTES
    );
    if let Some(expected) = expected_bytes {
        ensure!(
            meta.len() == expected,
            "sidecar carrier length mismatch: expected {expected} bytes, actual {} bytes",
            meta.len()
        );
    }
    Ok(())
}

fn validate_watermark_metadata(meta: &std::fs::Metadata) -> Result<()> {
    ensure!(
        meta.file_type().is_file(),
        "sidecar watermark is not a regular file"
    );
    ensure!(
        meta.len() <= protocol::MAX_WATERMARK_BYTES,
        "sidecar watermark length {} exceeds maximum {} bytes",
        meta.len(),
        protocol::MAX_WATERMARK_BYTES
    );
    Ok(())
}

fn format_worker_tids_json(by_pid: &BTreeMap<NamespacePid, Vec<u32>>) -> String {
    let mut out = String::from("{\"worker_tids\":{");
    for (idx, (pid, tids)) in by_pid.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        out.push('"');
        out.push_str(&pid.to_string());
        out.push_str("\":[");
        for (tidx, tid) in tids.iter().enumerate() {
            if tidx > 0 {
                out.push(',');
            }
            out.push_str(&tid.to_string());
        }
        out.push(']');
    }
    out.push_str("}}");
    out
}

fn all_peers_reported_worker_tids(
    peers_len: usize,
    by_pid: &BTreeMap<NamespacePid, Vec<u32>>,
) -> bool {
    peers_len > 0 && by_pid.len() == peers_len && by_pid.values().all(|tids| !tids.is_empty())
}

fn write_worker_tids_atomic(
    checkpoint_dir: &Path,
    by_pid: &BTreeMap<NamespacePid, Vec<u32>>,
) -> Result<()> {
    let path = checkpoint_dir.join(protocol::WORKER_TIDS_FILENAME);
    let mut payload = format_worker_tids_json(by_pid).into_bytes();
    payload.push(b'\n');
    let mut file = tempfile::NamedTempFile::new_in(checkpoint_dir)?;
    file.write_all(&payload)?;
    file.as_file().sync_all()?;
    file.persist_noclobber(&path)
        .with_context(|| format!("persist {}", path.display()))?;
    Ok(())
}

struct Peer {
    endpoint: PathBuf,
    socket_dir_fd: Option<Arc<OwnedFd>>,
    socket_name: String,
    namespace_pid: NamespacePid,
}

fn open_verified_socket_dir(socket_dir: &Path) -> Result<OwnedFd> {
    rustix::fs::open(
        socket_dir,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .map_err(std::io::Error::from)
    .with_context(|| {
        format!(
            "open socket directory {} without following symlinks",
            socket_dir.display()
        )
    })
}

fn verify_and_resolve_peer_socket(
    dir_fd: BorrowedFd<'_>,
    socket_name: &str,
    display_endpoint: &Path,
) -> Result<PathBuf> {
    let stat = rustix::fs::statat(dir_fd, socket_name, AtFlags::SYMLINK_NOFOLLOW)
        .map_err(std::io::Error::from)
        .with_context(|| format!("lstat socket {}", display_endpoint.display()))?;
    ensure!(
        FileType::from_raw_mode(stat.st_mode) == FileType::Socket,
        "{}: refusing non-socket entry (mode={:#o})",
        display_endpoint.display(),
        stat.st_mode
    );
    let fd_path = PathBuf::from(format!(
        "/proc/self/fd/{}/{socket_name}",
        dir_fd.as_raw_fd()
    ));
    SocketAddr::from_pathname(&fd_path)
        .with_context(|| format!("invalid descriptor socket path {}", fd_path.display()))?;
    if Path::new("/proc/self/fd").is_dir() {
        Ok(fd_path)
    } else {
        Ok(display_endpoint.to_path_buf())
    }
}

#[derive(Clone, Copy, Debug)]
enum RecordRequest {
    Inspect,
    BeginCheckpoint,
}

/// Bound the wait for a participant's reply. Saving and loading allocation contents
/// can take far longer than a control request.
fn request_timeout(request: &Request) -> Duration {
    match request {
        Request::Execute { operation, .. } => protocol::operation_timeout(*operation),
        Request::SaveAllocations { .. } | Request::SaveSidecarAllocations { .. } => {
            protocol::operation_timeout(Operation::SaveAllocations)
        }
        Request::LoadSidecarAllocations { .. } => {
            protocol::operation_timeout(Operation::LoadAllocations)
        }
        _ => protocol::control_timeout(),
    }
}

// Transport errors retain their cause. Remote refusals are application errors.
fn exchange(
    connect_endpoint: &Path,
    display_endpoint: &Path,
    request: &Request,
    descriptors: &[OwnedFd],
) -> Result<Response> {
    let display = display_endpoint.display();
    let socket = protocol::connect(connect_endpoint, protocol::control_timeout())
        .with_context(|| format!("{display}: {request:?}: connect failed"))?;
    let timeout = Some(request_timeout(request));
    socket
        .set_read_timeout(timeout)
        .with_context(|| format!("{display}: {request:?}: set read timeout failed"))?;
    socket
        .set_write_timeout(timeout)
        .with_context(|| format!("{display}: {request:?}: set write timeout failed"))?;
    let mut borrowed = Vec::with_capacity(descriptors.len());
    for fd in descriptors {
        borrowed.push(fd.as_fd());
    }
    protocol::send_fds(&socket, request, &borrowed)
        .with_context(|| format!("{display}: {request:?}: send failed"))?;
    let (response, fd): (Response, _) = protocol::receive(&socket)
        .with_context(|| format!("{display}: {request:?}: receive failed"))?;
    ensure!(
        fd.is_none(),
        "{display}: {request:?}: unexpected descriptor"
    );
    Ok(response)
}

impl Peer {
    fn request(&self, request: &Request) -> Result<Reply> {
        self.request_with_fds(request, &[])
    }

    fn request_with_fds(&self, request: &Request, descriptors: &[OwnedFd]) -> Result<Reply> {
        let connect_path = if let Some(dir_fd) = &self.socket_dir_fd {
            let borrowed = dir_fd.as_fd();
            let display = self.endpoint.display();
            verify_and_resolve_peer_socket(borrowed, &self.socket_name, &self.endpoint)
                .with_context(|| format!("{display}: {request:?}: connect failed"))?
        } else {
            self.endpoint.clone()
        };
        let response = exchange(&connect_path, &self.endpoint, request, descriptors)?;
        ensure!(
            response.namespace_pid == self.namespace_pid,
            "{}: namespace PID changed: expected {}, actual {}",
            self.endpoint.display(),
            self.namespace_pid,
            response.namespace_pid
        );
        response.result.map_err(anyhow::Error::msg)
    }

    fn records_with_workers(
        &self,
        request: RecordRequest,
        uploader_reserve_mib: Option<u64>,
    ) -> Result<(Vec<Record>, Vec<u32>)> {
        let namespace_pid = self.namespace_pid;
        let request = match request {
            RecordRequest::Inspect => Request::Inspect { namespace_pid },
            RecordRequest::BeginCheckpoint => Request::BeginCheckpoint {
                namespace_pid,
                uploader_reserve_mib,
            },
        };
        match self.request(&request)? {
            Reply::Inspection {
                records,
                worker_tids,
            } => Ok((records, worker_tids)),
            actual => bail!("expected inspection reply, actual {actual:?}"),
        }
    }

    fn set_hook_gate(&self, pause: bool) -> Result<Vec<u32>> {
        let namespace_pid = self.namespace_pid;
        let request = if pause {
            Request::PauseHooks { namespace_pid }
        } else {
            Request::ResumeHooks { namespace_pid }
        };
        match self.request(&request)? {
            Reply::HookGate {
                paused,
                worker_tids,
            } if paused == pause => Ok(worker_tids),
            actual => bail!("expected hook gate paused={pause}, actual {actual:?}"),
        }
    }

    fn execute(
        &self,
        operation: Operation,
        expected_bytes: u64,
        owners: Vec<AllocationOwner>,
        sidecar_mode: SidecarMode<'_>,
        active_peers: Option<u32>,
    ) -> Result<()> {
        if matches!(
            operation,
            Operation::SaveAllocations | Operation::LoadAllocations
        ) {
            ensure!(
                expected_bytes <= protocol::MAX_CARRIER_BYTES,
                "carrier size {expected_bytes} exceeds maximum {} bytes",
                protocol::MAX_CARRIER_BYTES
            );
        }
        let mut created_on_prepare: Option<(PathBuf, PathBuf)> = None;
        let mut verify_saved: Option<std::fs::File> = None;
        let mut remove_after_load: Option<(PathBuf, PathBuf)> = None;
        let cleanup_prepare = |paths: &Option<(PathBuf, PathBuf)>| {
            if let Some((carrier_path, wm_path)) = paths {
                let _ = std::fs::remove_file(carrier_path);
                let _ = std::fs::remove_file(wm_path);
            }
        };
        let exchange_result: Result<Reply> = (|| match (operation, sidecar_mode) {
            (
                Operation::SaveAllocations,
                SidecarMode::Prepare {
                    checkpoint_dir,
                    uploader_reserve_mib,
                },
            ) if expected_bytes > 0 => {
                let carriers_dir = checkpoint_dir.join("carriers");
                match std::fs::create_dir(&carriers_dir) {
                    Ok(()) => {}
                    Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => {}
                    Err(err) => {
                        return Err(err).with_context(|| {
                            format!(
                                "create sidecar carrier directory {}",
                                carriers_dir.display()
                            )
                        });
                    }
                }
                let carrier_path = sidecar_carrier_path(checkpoint_dir, self.namespace_pid);
                let wm_path = sidecar_watermark_path(checkpoint_dir, self.namespace_pid);
                let file = open_nofollow(
                    &carrier_path,
                    OFlags::CREATE | OFlags::EXCL | OFlags::RDWR,
                    Mode::RUSR | Mode::WUSR,
                )
                .with_context(|| format!("create sidecar carrier {}", carrier_path.display()))?;
                if let Err(err) = file
                    .metadata()
                    .context("stat sidecar carrier")
                    .and_then(|meta| validate_carrier_metadata(&meta, Some(0)))
                {
                    let _ = std::fs::remove_file(&carrier_path);
                    return Err(err);
                }
                let cloned_carrier = match file.try_clone() {
                    Ok(cloned) => cloned,
                    Err(err) => {
                        let _ = std::fs::remove_file(&carrier_path);
                        return Err(err).context("clone sidecar carrier descriptor");
                    }
                };
                let wm_file = match open_nofollow(
                    &wm_path,
                    OFlags::CREATE | OFlags::TRUNC | OFlags::RDWR,
                    Mode::RUSR | Mode::WUSR,
                ) {
                    Ok(wm_file) => wm_file,
                    Err(err) => {
                        let _ = std::fs::remove_file(&carrier_path);
                        return Err(err).with_context(|| {
                            format!("create sidecar watermark {}", wm_path.display())
                        });
                    }
                };
                if let Err(err) = wm_file
                    .metadata()
                    .context("stat sidecar watermark")
                    .and_then(|meta| validate_watermark_metadata(&meta))
                {
                    let _ = std::fs::remove_file(&carrier_path);
                    let _ = std::fs::remove_file(&wm_path);
                    return Err(err);
                }
                if let Err(err) = wm_file.write_all_at(&0u64.to_le_bytes(), 0) {
                    let _ = std::fs::remove_file(&carrier_path);
                    let _ = std::fs::remove_file(&wm_path);
                    return Err(err).with_context(|| {
                        format!("initialize sidecar watermark {}", wm_path.display())
                    });
                }
                created_on_prepare = Some((carrier_path, wm_path));
                verify_saved = Some(cloned_carrier);
                let fds = [OwnedFd::from(file), OwnedFd::from(wm_file)];
                let request = Request::SaveSidecarAllocations {
                    namespace_pid: self.namespace_pid,
                    owners,
                    uploader_reserve_mib,
                    active_peers,
                };
                self.request_with_fds(&request, &fds)
            }
            (Operation::SaveAllocations, _) => {
                let request = Request::SaveAllocations {
                    namespace_pid: self.namespace_pid,
                    owners,
                };
                self.request(&request)
            }
            (
                Operation::LoadAllocations,
                SidecarMode::Restore {
                    checkpoint_dir,
                    punch_holes,
                },
            ) if expected_bytes > 0 => {
                let carrier_path = sidecar_carrier_path(checkpoint_dir, self.namespace_pid);
                let wm_path = sidecar_watermark_path(checkpoint_dir, self.namespace_pid);
                let (file, effective_punch) = match open_nofollow(
                    &carrier_path,
                    if punch_holes {
                        OFlags::RDWR
                    } else {
                        OFlags::RDONLY
                    },
                    Mode::empty(),
                ) {
                    Ok(file) => (file, punch_holes),
                    Err(err)
                        if punch_holes
                            && matches!(
                                err.kind(),
                                std::io::ErrorKind::PermissionDenied
                                    | std::io::ErrorKind::ReadOnlyFilesystem
                            ) =>
                    {
                        let file = open_nofollow(&carrier_path, OFlags::RDONLY, Mode::empty())
                            .with_context(|| {
                                format!("open sidecar carrier {}", carrier_path.display())
                            })?;
                        (file, false)
                    }
                    Err(err) => {
                        return Err(err).with_context(|| {
                            format!("open sidecar carrier {}", carrier_path.display())
                        });
                    }
                };
                let meta = file
                    .metadata()
                    .with_context(|| format!("stat sidecar carrier {}", carrier_path.display()))?;
                validate_carrier_metadata(&meta, Some(expected_bytes)).with_context(|| {
                    format!("validate sidecar carrier {}", carrier_path.display())
                })?;
                if effective_punch {
                    remove_after_load = Some((carrier_path, wm_path));
                }
                let fds = [OwnedFd::from(file)];
                let request = Request::LoadSidecarAllocations {
                    namespace_pid: self.namespace_pid,
                    punch_holes: effective_punch,
                    expected_bytes: Some(expected_bytes),
                    active_peers,
                };
                self.request_with_fds(&request, &fds)
            }
            _ => {
                let request = Request::Execute {
                    namespace_pid: self.namespace_pid,
                    operation,
                };
                self.request(&request)
            }
        })();
        let reply = match exchange_result {
            Ok(reply) => reply,
            Err(err) => {
                cleanup_prepare(&created_on_prepare);
                return Err(err);
            }
        };
        match reply {
            Reply::Completed {
                operation: actual,
                bytes,
            } => {
                if actual != operation || bytes != expected_bytes {
                    cleanup_prepare(&created_on_prepare);
                    bail!(
                        "unexpected response or transfer size: expected operation {operation:?}, actual {actual:?}, expected_bytes {expected_bytes}, bytes {bytes}"
                    );
                }
                if let Some(saved_file) = verify_saved {
                    let check = saved_file
                        .metadata()
                        .context("stat saved sidecar carrier")
                        .and_then(|meta| validate_carrier_metadata(&meta, Some(expected_bytes)));
                    if let Err(err) = check {
                        cleanup_prepare(&created_on_prepare);
                        return Err(err);
                    }
                }
                if let Some((carrier_path, wm_path)) = remove_after_load {
                    let _ = std::fs::remove_file(carrier_path);
                    let _ = std::fs::remove_file(wm_path);
                }
                Ok(())
            }
            actual => {
                cleanup_prepare(&created_on_prepare);
                bail!(
                    "expected {operation:?} completion with {expected_bytes} bytes, actual {actual:?}"
                )
            }
        }
    }
}

fn count_active_carrier_peers(expected_bytes: &[u64]) -> u32 {
    let active = expected_bytes.iter().filter(|&&b| b > 0).count().max(1);
    u32::try_from(active).unwrap_or(u32::MAX)
}

fn count_active_carrier_peers_for_allocations(
    peers: &[Peer],
    allocations: &[AllocationSummary],
) -> u32 {
    let active = peers
        .iter()
        .filter(|peer| {
            allocations
                .iter()
                .any(|a| a.uses_host_carrier() && a.owner_pid == peer.namespace_pid && a.size > 0)
        })
        .count()
        .max(1);
    u32::try_from(active).unwrap_or(u32::MAX)
}

/// Every rank must reply before a phase can advance, so a bounded worker pool could
/// deadlock a rank waiting for an exchange that has not started. Every started exchange
/// is joined even if a participant fails.
fn command_all(
    peers: &[Peer],
    operation: Operation,
    allocations: &[AllocationSummary],
    sidecar_mode: SidecarMode<'_>,
) -> Result<()> {
    let expected_bytes: Vec<_> = peers
        .iter()
        .map(|peer| {
            allocations
                .iter()
                .filter(|a| a.uses_host_carrier() && a.owner_pid == peer.namespace_pid)
                .try_fold(0u64, |sum, a| {
                    sum.checked_add(a.size).context("allocation size overflow")
                })
                .with_context(|| {
                    format!(
                        "participant {} ({})",
                        peer.namespace_pid,
                        peer.endpoint.display()
                    )
                })
        })
        .collect::<Result<_>>()?;
    let active_peers = Some(count_active_carrier_peers(&expected_bytes));
    std::thread::scope(|scope| {
        let mut jobs = Vec::with_capacity(peers.len());
        let mut failures = Vec::new();
        for (peer, bytes) in peers.iter().zip(expected_bytes) {
            let owners = if operation == Operation::SaveAllocations {
                allocations
                    .iter()
                    .filter(|a| a.uses_host_carrier() && a.holders.contains(&peer.namespace_pid))
                    .map(|a| AllocationOwner {
                        allocation: a.reference,
                        owner_pid: a.owner_pid,
                    })
                    .collect()
            } else {
                Vec::new()
            };
            match std::thread::Builder::new().spawn_scoped(scope, move || {
                peer.execute(operation, bytes, owners, sidecar_mode, active_peers)
            }) {
                Ok(job) => jobs.push((peer, job)),
                Err(error) => failures.push(format!(
                    "participant {} ({}): could not start exchange: {error}",
                    peer.namespace_pid,
                    peer.endpoint.display()
                )),
            }
        }
        for (peer, job) in jobs {
            let participant = format!(
                "participant {} ({})",
                peer.namespace_pid,
                peer.endpoint.display()
            );
            match job.join() {
                Ok(Ok(())) => {}
                Ok(Err(error)) => {
                    failures.push(format!("{participant}: {error:#}"));
                }
                Err(payload) => {
                    let message = payload
                        .downcast_ref::<&str>()
                        .copied()
                        .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
                        .unwrap_or("non-string panic payload");
                    failures.push(format!("{participant}: exchange panicked: {message}"));
                }
            }
        }
        ensure!(failures.is_empty(), "{}", failures.join("\n"));
        Ok(())
    })
}

fn collect_records(peers: &[Peer], request: RecordRequest) -> Result<Manifest> {
    collect_records_with_workers(peers, request, None).map(|(manifest, _)| manifest)
}

fn collect_records_with_workers(
    peers: &[Peer],
    request: RecordRequest,
    uploader_reserve_mib: Option<u64>,
) -> Result<(Manifest, BTreeMap<NamespacePid, Vec<u32>>)> {
    if peers.len() <= 1 {
        let mut manifest = Manifest::new();
        let mut workers = BTreeMap::new();
        for peer in peers {
            let (records, tids) = peer
                .records_with_workers(request, uploader_reserve_mib)
                .with_context(|| {
                    format!(
                        "{request:?}: participant {} ({})",
                        peer.namespace_pid,
                        peer.endpoint.display()
                    )
                })?;
            manifest.insert(peer.namespace_pid, records);
            workers.insert(peer.namespace_pid, tids);
        }
        return Ok((manifest, workers));
    }
    std::thread::scope(|scope| {
        let mut jobs = Vec::with_capacity(peers.len());
        let mut failures = Vec::new();
        for peer in peers {
            match std::thread::Builder::new().spawn_scoped(scope, move || {
                peer.records_with_workers(request, uploader_reserve_mib)
                    .with_context(|| {
                        format!(
                            "{request:?}: participant {} ({})",
                            peer.namespace_pid,
                            peer.endpoint.display()
                        )
                    })
            }) {
                Ok(job) => jobs.push((peer, job)),
                Err(error) => failures.push(format!(
                    "{request:?}: participant {} ({}): could not start exchange: {error}",
                    peer.namespace_pid,
                    peer.endpoint.display()
                )),
            }
        }
        let mut manifest = Manifest::new();
        let mut workers = BTreeMap::new();
        for (peer, job) in jobs {
            let participant = format!(
                "{request:?}: participant {} ({})",
                peer.namespace_pid,
                peer.endpoint.display()
            );
            match job.join() {
                Ok(Ok((records, tids))) => {
                    manifest.insert(peer.namespace_pid, records);
                    workers.insert(peer.namespace_pid, tids);
                }
                Ok(Err(error)) => {
                    failures.push(format!("{error:#}"));
                }
                Err(payload) => {
                    let message = payload
                        .downcast_ref::<&str>()
                        .copied()
                        .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
                        .unwrap_or("non-string panic payload");
                    failures.push(format!("{participant}: exchange panicked: {message}"));
                }
            }
        }
        ensure!(failures.is_empty(), "{}", failures.join("\n"));
        Ok((manifest, workers))
    })
}

fn set_hook_gate_all(peers: &[Peer], pause: bool) -> Result<BTreeMap<NamespacePid, Vec<u32>>> {
    let label = if pause { "PauseHooks" } else { "ResumeHooks" };
    let result: Result<BTreeMap<NamespacePid, Vec<u32>>> = std::thread::scope(|scope| {
        let mut jobs = Vec::with_capacity(peers.len());
        let mut failures = Vec::new();
        for peer in peers {
            match std::thread::Builder::new().spawn_scoped(scope, move || {
                peer.set_hook_gate(pause).with_context(|| {
                    format!(
                        "{label}: participant {} ({})",
                        peer.namespace_pid,
                        peer.endpoint.display()
                    )
                })
            }) {
                Ok(job) => jobs.push((peer, job)),
                Err(error) => failures.push(format!(
                    "{label}: participant {} ({}): could not start exchange: {error}",
                    peer.namespace_pid,
                    peer.endpoint.display()
                )),
            }
        }
        let mut workers = BTreeMap::new();
        for (peer, job) in jobs {
            let participant = format!(
                "{label}: participant {} ({})",
                peer.namespace_pid,
                peer.endpoint.display()
            );
            match job.join() {
                Ok(Ok(tids)) => {
                    workers.insert(peer.namespace_pid, tids);
                }
                Ok(Err(error)) => failures.push(format!("{error:#}")),
                Err(payload) => {
                    let message = payload
                        .downcast_ref::<&str>()
                        .copied()
                        .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
                        .unwrap_or("non-string panic payload");
                    failures.push(format!("{participant}: exchange panicked: {message}"));
                }
            }
        }
        ensure!(failures.is_empty(), "{}", failures.join("\n"));
        Ok(workers)
    });
    if pause && result.is_err() {
        // Best-effort resume on all peers so a partial multi-rank pause never leaves a
        // subset of participants parked in HOOK_GATE.
        std::thread::scope(|scope| {
            for peer in peers {
                let _ = std::thread::Builder::new().spawn_scoped(scope, move || {
                    let _ = peer.set_hook_gate(false);
                });
            }
        });
    }
    result
}

fn run() -> Result<()> {
    let args = Arguments::parse();
    ensure!(
        args.inspect || args.pause_hooks || args.resume_hooks || args.prepare || args.restore,
        "an action is required"
    );
    ensure!(
        args.socket_dir.starts_with('/'),
        "--socket-dir must be an absolute path"
    );
    let socket_dir = Path::new(&args.socket_dir);
    let socket_dir_fd = Arc::new(open_verified_socket_dir(socket_dir)?);
    let mut seen = BTreeSet::new();
    let mut peers = Vec::with_capacity(args.processes.len());
    for namespace_pid in args.processes {
        ensure!(seen.insert(namespace_pid), "duplicate namespace PID");
        let endpoint = protocol::socket_path(socket_dir, namespace_pid);
        let socket_name = format!("cuinterpose-{namespace_pid}.sock");
        // Reject paths that exceed sockaddr_un or contain a NUL before contacting peers.
        SocketAddr::from_pathname(&endpoint)
            .with_context(|| format!("invalid socket path {}", endpoint.display()))?;
        peers.push(Peer {
            endpoint,
            socket_dir_fd: Some(Arc::clone(&socket_dir_fd)),
            socket_name,
            namespace_pid,
        });
    }
    let total_start = Instant::now();
    if args.pause_hooks || args.resume_hooks {
        let pause = args.pause_hooks;
        let worker_tids = set_hook_gate_all(&peers, pause)?;
        if pause && all_peers_reported_worker_tids(peers.len(), &worker_tids) {
            println!("{}", format_worker_tids_json(&worker_tids));
        }
        eprintln!(
            "cuinterpose-coordinator timings: action={} peers={} total_ms={}",
            if pause { "pause_hooks" } else { "resume_hooks" },
            peers.len(),
            total_start.elapsed().as_millis(),
        );
        return Ok(());
    }
    if args.inspect {
        // Preflight inspection does not freeze the registry, so preparation must
        // validate it again after BeginCheckpoint prevents application mutations.
        let inspect_start = Instant::now();
        topology::validate(&collect_records(&peers, RecordRequest::Inspect)?)?;
        eprintln!(
            "cuinterpose-coordinator timings: action=inspect peers={} inspect_ms={} total_ms={}",
            peers.len(),
            inspect_start.elapsed().as_millis(),
            total_start.elapsed().as_millis(),
        );
        return Ok(());
    }
    let checkpoint_dir = args
        .checkpoint_dir
        .context("--checkpoint-dir is required")?;
    let path = checkpoint_dir.join("cuinterpose.state");
    let expected = if args.prepare {
        // Reject existing output before BeginCheckpoint freezes any participant.
        match std::fs::symlink_metadata(&path) {
            Ok(_) => bail!(
                "{} already exists; use a new checkpoint directory",
                path.display()
            ),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        Manifest::new()
    } else {
        state::read(&path).with_context(|| format!("cannot parse {}", path.display()))?
    };
    if args.restore {
        ensure!(
            seen.iter().eq(expected.keys()),
            "restored processes do not match the checkpointed participants"
        );
    }
    let prepare_uploader_reserve_mib = if args.prepare {
        resolve_prepare_uploader_reserve_mib(args.uploader_reserve_mib)
    } else {
        None
    };
    // BeginCheckpoint freezes registries, not GPU work. From this point preparation
    // is fail-stop: callers must abandon the checkpoint and all source processes.
    let inspect_start = Instant::now();
    let (mut participants, worker_tids) = collect_records_with_workers(
        &peers,
        if args.prepare {
            RecordRequest::BeginCheckpoint
        } else {
            RecordRequest::Inspect
        },
        prepare_uploader_reserve_mib,
    )?;
    let inspected_allocations = topology::validate(&participants)?;
    let mut inspect_dur = inspect_start.elapsed();
    if args.prepare {
        let allocations = inspected_allocations;
        let active_carrier_peers = count_active_carrier_peers_for_allocations(&peers, &allocations);
        let save_mode = SidecarMode::Prepare {
            checkpoint_dir: &checkpoint_dir,
            uploader_reserve_mib: prepare_uploader_reserve_mib,
        };
        let phase_start = Instant::now();
        command_all(&peers, Operation::PrepareMulticast, &[], SidecarMode::None)
            .context("PrepareMulticast")?;
        let prepare_multicast_ms = phase_start.elapsed().as_millis();

        let phase_start = Instant::now();
        command_all(&peers, Operation::SaveAllocations, &allocations, save_mode)
            .context("SaveAllocations")?;
        let save_allocations_ms = phase_start.elapsed().as_millis();

        let phase_start = Instant::now();
        command_all(&peers, Operation::PrepareUnicast, &[], SidecarMode::None)
            .context("PrepareUnicast")?;
        let prepare_unicast_ms = phase_start.elapsed().as_millis();

        // Publication failure is also fail-stop, even if publication succeeded before a
        // directory sync failed. Prepared processes cannot resume safely.
        let phase_start = Instant::now();
        state::write_atomic(&path, &mut participants)
            .with_context(|| format!("publish checkpoint state {}", path.display()))?;
        if all_peers_reported_worker_tids(peers.len(), &worker_tids) {
            write_worker_tids_atomic(&checkpoint_dir, &worker_tids).with_context(|| {
                format!(
                    "publish worker TIDs {}",
                    checkpoint_dir
                        .join(protocol::WORKER_TIDS_FILENAME)
                        .display()
                )
            })?;
        }
        let publish_state_ms = phase_start.elapsed().as_millis();
        eprintln!(
            "cuinterpose-coordinator timings: action=prepare peers={} active_carrier_peers={} inspect_ms={} prepare_multicast_ms={} save_allocations_ms={} prepare_unicast_ms={} publish_state_ms={} total_ms={}",
            peers.len(),
            active_carrier_peers,
            inspect_dur.as_millis(),
            prepare_multicast_ms,
            save_allocations_ms,
            prepare_unicast_ms,
            publish_state_ms,
            total_start.elapsed().as_millis(),
        );
    } else {
        let validate_expected_start = Instant::now();
        let allocations = topology::validate(&expected)?;
        let active_carrier_peers = count_active_carrier_peers_for_allocations(&peers, &allocations);
        inspect_dur += validate_expected_start.elapsed();
        drop(inspected_allocations);
        drop(participants);
        let load_mode = SidecarMode::Restore {
            checkpoint_dir: &checkpoint_dir,
            punch_holes: !args.keep_sidecar,
        };
        let phase_start = Instant::now();
        command_all(&peers, Operation::LoadAllocations, &allocations, load_mode)
            .context("LoadAllocations")?;
        let load_allocations_ms = phase_start.elapsed().as_millis();

        let phase_start = Instant::now();
        command_all(&peers, Operation::RestoreUnicast, &[], SidecarMode::None)
            .context("RestoreUnicast")?;
        let restore_unicast_ms = phase_start.elapsed().as_millis();

        let phase_start = Instant::now();
        for operation in [
            Operation::RestoreMulticastCreators,
            Operation::RestoreMulticastImporters,
            Operation::RestoreMulticastDevices,
            Operation::RestoreMulticastBindings,
        ] {
            command_all(&peers, operation, &[], SidecarMode::None)
                .with_context(|| format!("{operation:?}"))?;
        }
        let restore_multicast_ms = phase_start.elapsed().as_millis();

        let verify_start = Instant::now();
        let participants = collect_records(&peers, RecordRequest::Inspect)
            .context("inspect restored participants")?;
        for (id, actual) in &participants {
            let expected = expected
                .get(id)
                .with_context(|| format!("restored participant {id} is not in the manifest"))?;
            let norm_actual = normalize_records_for_restore_check(actual);
            let norm_expected = normalize_records_for_restore_check(expected);
            ensure!(
                norm_actual.len() == norm_expected.len(),
                "restored topology does not match the checkpoint for participant {id}: expected {} records, actual {} records",
                norm_expected.len(),
                norm_actual.len()
            );
            if let Some((index, (actual_rec, expected_rec))) = norm_actual
                .iter()
                .zip(norm_expected.iter())
                .enumerate()
                .find(|(_, (a, e))| a != e)
            {
                bail!(
                    "restored topology does not match the checkpoint for participant {id}: record {index}: expected {expected_rec:?}, actual {actual_rec:?}"
                );
            }
        }
        inspect_dur += verify_start.elapsed();
        eprintln!(
            "cuinterpose-coordinator timings: action=restore peers={} active_carrier_peers={} inspect_ms={} load_allocations_ms={} restore_unicast_ms={} restore_multicast_ms={} total_ms={}",
            peers.len(),
            active_carrier_peers,
            inspect_dur.as_millis(),
            load_allocations_ms,
            restore_unicast_ms,
            restore_multicast_ms,
            total_start.elapsed().as_millis(),
        );
    }
    Ok(())
}

fn normalize_records_for_restore_check(records: &[Record]) -> Vec<Record> {
    use cudarc::driver::sys::CUmemLocationType;
    const HOST_NUMA_TYPE: u32 = CUmemLocationType::CU_MEM_LOCATION_TYPE_HOST_NUMA as u32;

    let normalize_access = |access: &mut Vec<protocol::MemoryAccess>| {
        for entry in access.iter_mut() {
            if entry.location.location_type == HOST_NUMA_TYPE {
                entry.location.id = 0;
            }
        }
        access.sort();
        let mut deduped: Vec<protocol::MemoryAccess> = Vec::with_capacity(access.len());
        for entry in access.drain(..) {
            if let Some(prev) = deduped.iter_mut().find(|e| e.location == entry.location) {
                prev.flags = prev.flags.max(entry.flags);
            } else {
                deduped.push(entry);
            }
        }
        *access = deduped;
    };

    let mut normalized: Vec<Record> = records
        .iter()
        .cloned()
        .map(|mut rec| {
            match &mut rec {
                Record::Allocation { location, .. } if location.location_type == HOST_NUMA_TYPE => {
                    location.id = 0;
                }
                Record::Mapping { access, .. } | Record::MulticastMapping { access, .. } => {
                    normalize_access(access);
                }
                _ => {}
            }
            rec
        })
        .collect();
    normalized.sort();
    normalized
}

#[repr(C)]
struct CapUserHeaderV3 {
    version: u32,
    pid: i32,
}

#[repr(C)]
#[derive(Copy, Clone, Default)]
struct CapUserDataV3 {
    effective: u32,
    permitted: u32,
    inheritable: u32,
}

const LINUX_CAPABILITY_VERSION_3: u32 = 0x2008_0522;
const CAP_DAC_OVERRIDE_BIT: u32 = 1u32 << 1;

fn set_non_dumpable() -> std::io::Result<()> {
    // SAFETY: PR_SET_DUMPABLE(0) takes integer arguments only and marks this
    // process non-dumpable so /proc/<coord_pid>/fd/* remains root:root 0500
    // immediately after exec inside the workload PID namespace.
    let rc = unsafe { libc::prctl(libc::PR_SET_DUMPABLE, 0, 0, 0, 0) };
    if rc < 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(())
}

fn drop_exec_guard_caps() -> std::io::Result<()> {
    // criu-agent-nsenter retains CAP_SYS_PTRACE across execveat so kernel
    // ptrace_may_access rejects container-root ptrace/procfs inspection during
    // the brief execve dumpable=1 window. Once PR_SET_DUMPABLE=0 is set above,
    // immediately narrow Permitted/Effective capabilities to CAP_DAC_OVERRIDE
    // (or empty when invoked unprivileged in unit tests).
    unsafe {
        let _ = libc::prctl(
            libc::PR_CAP_AMBIENT,
            libc::PR_CAP_AMBIENT_CLEAR_ALL,
            0,
            0,
            0,
        );
    }
    let mut hdr = CapUserHeaderV3 {
        version: LINUX_CAPABILITY_VERSION_3,
        pid: 0,
    };
    let mut data = [CapUserDataV3::default(); 2];
    let get_rc = unsafe {
        libc::syscall(
            libc::SYS_capget,
            &mut hdr as *mut CapUserHeaderV3,
            data.as_mut_ptr(),
        )
    };
    if get_rc < 0 {
        return Err(std::io::Error::last_os_error());
    }
    data[0].permitted &= CAP_DAC_OVERRIDE_BIT;
    data[0].effective &= CAP_DAC_OVERRIDE_BIT;
    data[0].inheritable = 0;
    data[1] = CapUserDataV3::default();
    let set_rc = unsafe {
        libc::syscall(
            libc::SYS_capset,
            &mut hdr as *mut CapUserHeaderV3,
            data.as_ptr(),
        )
    };
    if set_rc < 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(())
}

fn harden_process_post_exec() -> std::io::Result<()> {
    set_non_dumpable()?;
    drop_exec_guard_caps()
}

fn main() -> std::process::ExitCode {
    if let Err(error) = harden_process_post_exec() {
        eprintln!("cuinterpose-coordinator: failed post-exec process hardening: {error}");
        return std::process::ExitCode::FAILURE;
    }
    match run() {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("cuinterpose-coordinator: {error:#}");
            std::process::ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::process::Command;

    /// Marks the child process that checks timeouts in its own environment.
    const CHILD: &str = "CUINTERPOSE_TIMEOUT_TEST_CHILD";

    #[test]
    fn harden_process_post_exec_sets_non_dumpable_and_narrows_caps() {
        const HARDEN_CHILD: &str = "CUINTERPOSE_HARDEN_TEST_CHILD";
        if std::env::var_os(HARDEN_CHILD).is_none() {
            let name = "tests::harden_process_post_exec_sets_non_dumpable_and_narrows_caps";
            let output = Command::new(std::env::current_exe().unwrap())
                .args(["--exact", name])
                .env(HARDEN_CHILD, "1")
                .output()
                .unwrap();
            let stdout = String::from_utf8_lossy(&output.stdout);
            assert!(
                output.status.success() && stdout.contains("1 passed;"),
                "child test failed: status={:?}\nstdout={stdout}\nstderr={}",
                output.status,
                String::from_utf8_lossy(&output.stderr)
            );
            return;
        }
        harden_process_post_exec().expect("harden_process_post_exec must succeed");
        let dumpable = unsafe { libc::prctl(libc::PR_GET_DUMPABLE, 0, 0, 0, 0) };
        assert_eq!(dumpable, 0, "expected PR_GET_DUMPABLE == 0 after hardening");
        let mut hdr = CapUserHeaderV3 {
            version: LINUX_CAPABILITY_VERSION_3,
            pid: 0,
        };
        let mut data = [CapUserDataV3::default(); 2];
        let rc = unsafe {
            libc::syscall(
                libc::SYS_capget,
                &mut hdr as *mut CapUserHeaderV3,
                data.as_mut_ptr(),
            )
        };
        assert_eq!(rc, 0);
        assert_eq!(data[0].effective & !CAP_DAC_OVERRIDE_BIT, 0);
        assert_eq!(data[0].permitted & !CAP_DAC_OVERRIDE_BIT, 0);
        assert_eq!(data[1].effective, 0);
        assert_eq!(data[1].permitted, 0);
    }

    #[test]
    fn save_and_load_use_the_carrier_timeout_and_other_requests_the_control_timeout() {
        // Setting variables here would race other tests, so the test binary runs this test
        // again in a child process. Its timeouts differ from each other and from the
        // defaults, so ignoring or misnaming either variable changes the result.
        if std::env::var_os(CHILD).is_none() {
            let name = "tests::save_and_load_use_the_carrier_timeout_and_other_requests_the_control_timeout";
            let output = Command::new(std::env::current_exe().unwrap())
                .args(["--exact", name])
                .env(CHILD, "1")
                .env("SNAPSHOT_CONTROL_TIMEOUT_SECONDS", "20")
                .env("SNAPSHOT_CARRIER_TIMEOUT_SECONDS", "7200")
                .output()
                .unwrap();
            let stdout = String::from_utf8_lossy(&output.stdout);
            // A filter that matches no test also succeeds.
            assert!(
                output.status.success() && stdout.contains("1 passed"),
                "{stdout}{}",
                String::from_utf8_lossy(&output.stderr)
            );
            return;
        }
        let [control, carrier] = [20, 7200].map(Duration::from_secs);
        let namespace_pid = 1;
        let execute = |operation| Request::Execute {
            namespace_pid,
            operation,
        };
        let cases = [
            (
                Request::BeginCheckpoint {
                    namespace_pid,
                    uploader_reserve_mib: None,
                },
                control,
            ),
            (Request::Inspect { namespace_pid }, control),
            (Request::PauseHooks { namespace_pid }, control),
            (Request::ResumeHooks { namespace_pid }, control),
            (
                Request::Export {
                    namespace_pid,
                    allocation: test_records::A,
                },
                control,
            ),
            (
                Request::SaveAllocations {
                    namespace_pid,
                    owners: Vec::new(),
                },
                carrier,
            ),
            (
                Request::SaveSidecarAllocations {
                    namespace_pid,
                    owners: Vec::new(),
                    uploader_reserve_mib: None,
                    active_peers: None,
                },
                carrier,
            ),
            (
                Request::LoadSidecarAllocations {
                    namespace_pid,
                    punch_holes: true,
                    expected_bytes: Some(4096),
                    active_peers: None,
                },
                carrier,
            ),
            (execute(Operation::PrepareMulticast), control),
            (execute(Operation::SaveAllocations), carrier),
            (execute(Operation::PrepareUnicast), control),
            (execute(Operation::LoadAllocations), carrier),
            (execute(Operation::RestoreUnicast), control),
            (execute(Operation::RestoreMulticastCreators), control),
            (execute(Operation::RestoreMulticastImporters), control),
            (execute(Operation::RestoreMulticastDevices), control),
            (execute(Operation::RestoreMulticastBindings), control),
        ];
        for (request, expected) in cases {
            assert_eq!(request_timeout(&request), expected, "{request:?}");
        }
    }

    #[test]
    fn collect_records_queries_all_peers_in_parallel_into_deterministic_manifest() {
        use std::os::unix::net::UnixListener;
        use std::sync::{Arc, Barrier};

        let dir = std::env::temp_dir().join(format!(
            "cuinterpose-collect-parallel-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        // Scrambled input order verifies both concurrent execution (all 4 peers block on a
        // 4-party barrier before replying) and deterministic BTreeMap output key ordering.
        let pids = [40u32, 10u32, 30u32, 20u32];
        let barrier = Arc::new(Barrier::new(pids.len()));
        let mut peers = Vec::new();
        let mut servers = Vec::new();

        for &nspid in &pids {
            let endpoint = protocol::socket_path(&dir, nspid);
            let listener = UnixListener::bind(&endpoint).unwrap();
            let b = Arc::clone(&barrier);
            servers.push(std::thread::spawn(move || {
                let (socket, _) = listener.accept().unwrap();
                let (req, fd): (Request, _) = protocol::receive(&socket).unwrap();
                assert!(fd.is_none());
                assert!(matches!(
                    req,
                    Request::Inspect { namespace_pid } if namespace_pid == nspid
                ));
                // Would deadlock under serial `collect_records`!
                b.wait();
                let resp = Response {
                    namespace_pid: nspid,
                    result: Ok(Reply::Inspection {
                        records: Vec::new(),
                        worker_tids: Vec::new(),
                    }),
                };
                protocol::send_fds(&socket, &resp, &[]).unwrap();
            }));
            peers.push(Peer {
                endpoint,
                socket_dir_fd: None,
                socket_name: format!("cuinterpose-{nspid}.sock"),
                namespace_pid: nspid,
            });
        }

        let manifest = collect_records(&peers, RecordRequest::Inspect).unwrap();
        for server in servers {
            server.join().unwrap();
        }
        let keys: Vec<NamespacePid> = manifest.keys().copied().collect();
        assert_eq!(keys, vec![10, 20, 30, 40]);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn set_hook_gate_all_rolls_back_paused_peers_when_one_peer_fails() {
        use std::os::unix::net::UnixListener;

        let dir = std::env::temp_dir().join(format!(
            "cuinterpose-hook-gate-rollback-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let ep1 = protocol::socket_path(&dir, 10);
        let ep2 = protocol::socket_path(&dir, 20);
        let l1 = UnixListener::bind(&ep1).unwrap();
        let l2 = UnixListener::bind(&ep2).unwrap();

        let s1 = std::thread::spawn(move || {
            let (sock1, _) = l1.accept().unwrap();
            let (req1, _): (Request, _) = protocol::receive(&sock1).unwrap();
            assert!(matches!(req1, Request::PauseHooks { namespace_pid: 10 }));
            protocol::send_fds(
                &sock1,
                &Response {
                    namespace_pid: 10,
                    result: Ok(Reply::HookGate {
                        paused: true,
                        worker_tids: vec![101, 102],
                    }),
                },
                &[],
            )
            .unwrap();
            // Expect automatic rollback ResumeHooks!
            let (sock2, _) = l1.accept().unwrap();
            let (req2, _): (Request, _) = protocol::receive(&sock2).unwrap();
            assert!(matches!(req2, Request::ResumeHooks { namespace_pid: 10 }));
            protocol::send_fds(
                &sock2,
                &Response {
                    namespace_pid: 10,
                    result: Ok(Reply::HookGate {
                        paused: false,
                        worker_tids: vec![101, 102],
                    }),
                },
                &[],
            )
            .unwrap();
        });
        let s2 = std::thread::spawn(move || {
            let (sock1, _) = l2.accept().unwrap();
            let (req1, _): (Request, _) = protocol::receive(&sock1).unwrap();
            assert!(matches!(req1, Request::PauseHooks { namespace_pid: 20 }));
            protocol::send_fds(
                &sock1,
                &Response {
                    namespace_pid: 20,
                    result: Err(
                        "cannot pause cuinterpose hooks: CUDA error CUDA_ERROR_NOT_READY".into(),
                    ),
                },
                &[],
            )
            .unwrap();
            let (sock2, _) = l2.accept().unwrap();
            let (req2, _): (Request, _) = protocol::receive(&sock2).unwrap();
            assert!(matches!(req2, Request::ResumeHooks { namespace_pid: 20 }));
            protocol::send_fds(
                &sock2,
                &Response {
                    namespace_pid: 20,
                    result: Ok(Reply::HookGate {
                        paused: false,
                        worker_tids: Vec::new(),
                    }),
                },
                &[],
            )
            .unwrap();
        });

        let peers = [
            Peer {
                endpoint: ep1,
                socket_dir_fd: None,
                socket_name: String::from("cuinterpose-10.sock"),
                namespace_pid: 10,
            },
            Peer {
                endpoint: ep2,
                socket_dir_fd: None,
                socket_name: String::from("cuinterpose-20.sock"),
                namespace_pid: 20,
            },
        ];
        let err = set_hook_gate_all(&peers, true).unwrap_err();
        assert!(format!("{err:#}").contains("CUDA_ERROR_NOT_READY"));
        s1.join().unwrap();
        s2.join().unwrap();

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn normalize_records_accepts_cross_socket_host_numa_remap_and_rejects_device_drift() {
        use cudarc::driver::sys::CUmemLocationType;
        use cuinterpose_protocol::{AllocationReference, MemoryAccess, MemoryLocation};

        let dev_type = CUmemLocationType::CU_MEM_LOCATION_TYPE_DEVICE as u32;
        let numa_type = CUmemLocationType::CU_MEM_LOCATION_TYPE_HOST_NUMA as u32;
        let alloc_ref = AllocationReference {
            creator_pid: 108,
            id: [0x42; 16],
        };
        let expected = vec![
            Record::Allocation {
                allocation: alloc_ref,
                shared: true,
                peer_access_granted: false,
                size: 2 * 1024 * 1024,
                allocation_type: 1,
                handle_types: 1,
                location: MemoryLocation {
                    location_type: numa_type,
                    id: 1,
                },
                virtual_allocation_handle_count: 1,
            },
            Record::Mapping {
                allocation: alloc_ref,
                address: 0x7f00_0000_0000,
                size: 2 * 1024 * 1024,
                offset: 0,
                access: vec![
                    MemoryAccess {
                        location: MemoryLocation {
                            location_type: dev_type,
                            id: 0,
                        },
                        flags: 3,
                    },
                    MemoryAccess {
                        location: MemoryLocation {
                            location_type: numa_type,
                            id: 1,
                        },
                        flags: 3,
                    },
                ],
            },
        ];
        let actual_remapped_numa = vec![
            Record::Mapping {
                allocation: alloc_ref,
                address: 0x7f00_0000_0000,
                size: 2 * 1024 * 1024,
                offset: 0,
                access: vec![
                    MemoryAccess {
                        location: MemoryLocation {
                            location_type: numa_type,
                            id: 0,
                        },
                        flags: 3,
                    },
                    MemoryAccess {
                        location: MemoryLocation {
                            location_type: dev_type,
                            id: 0,
                        },
                        flags: 3,
                    },
                ],
            },
            Record::Allocation {
                allocation: alloc_ref,
                shared: true,
                peer_access_granted: false,
                size: 2 * 1024 * 1024,
                allocation_type: 1,
                handle_types: 1,
                location: MemoryLocation {
                    location_type: numa_type,
                    id: 0,
                },
                virtual_allocation_handle_count: 1,
            },
        ];
        assert_eq!(
            normalize_records_for_restore_check(&actual_remapped_numa),
            normalize_records_for_restore_check(&expected)
        );

        let mut wrong_device = actual_remapped_numa.clone();
        if let Record::Mapping { access, .. } = &mut wrong_device[0] {
            access[1].location.id = 1;
        }
        assert_ne!(
            normalize_records_for_restore_check(&wrong_device),
            normalize_records_for_restore_check(&expected)
        );
    }

    #[test]
    fn carrier_metadata_and_worker_tids_helpers_enforce_bounds_and_format() {
        let dir = tempfile::tempdir().unwrap();
        let regular_path = dir.path().join("carrier.bin");
        std::fs::write(&regular_path, vec![0xabu8; 512]).unwrap();
        let regular_meta = std::fs::metadata(&regular_path).unwrap();
        assert!(validate_carrier_metadata(&regular_meta, None).is_ok());
        assert!(validate_carrier_metadata(&regular_meta, Some(512)).is_ok());
        assert!(validate_carrier_metadata(&regular_meta, Some(256)).is_err());

        let dev_null_meta = std::fs::metadata("/dev/null").unwrap();
        assert!(validate_carrier_metadata(&dev_null_meta, None).is_err());
        assert!(validate_watermark_metadata(&dev_null_meta).is_err());

        let symlink_path = dir.path().join("carrier.lnk");
        std::os::unix::fs::symlink(&regular_path, &symlink_path).unwrap();
        assert!(open_nofollow(&symlink_path, OFlags::RDONLY, Mode::empty()).is_err());

        let tids = BTreeMap::from([(1u32, vec![11u32, 12u32]), (2u32, vec![21u32])]);
        assert!(all_peers_reported_worker_tids(2, &tids));
        assert!(!all_peers_reported_worker_tids(
            2,
            &BTreeMap::from([(1u32, vec![11u32]), (2u32, Vec::new())])
        ));
        assert_eq!(
            format_worker_tids_json(&tids),
            "{\"worker_tids\":{\"1\":[11,12],\"2\":[21]}}"
        );
        write_worker_tids_atomic(dir.path(), &tids).unwrap();
        assert_eq!(
            std::fs::read_to_string(dir.path().join(protocol::WORKER_TIDS_FILENAME)).unwrap(),
            "{\"worker_tids\":{\"1\":[11,12],\"2\":[21]}}\n"
        );
    }

    #[test]
    fn socket_dir_confinement_rejects_symlinks_and_non_sockets() {
        let base = tempfile::tempdir().unwrap();
        let real_dir = base.path().join("real-tmp");
        std::fs::create_dir(&real_dir).unwrap();
        let sym_dir = base.path().join("sym-tmp");
        std::os::unix::fs::symlink(&real_dir, &sym_dir).unwrap();

        assert!(open_verified_socket_dir(&sym_dir).is_err());

        let dir_fd = open_verified_socket_dir(&real_dir).unwrap();
        let borrowed = dir_fd.as_fd();
        let reg_sock = real_dir.join("cuinterpose-7.sock");
        std::fs::write(&reg_sock, b"not-a-socket").unwrap();
        let reg_res = verify_and_resolve_peer_socket(borrowed, "cuinterpose-7.sock", &reg_sock);
        assert!(reg_res.is_err());

        let real_sock = real_dir.join("cuinterpose-8.sock");
        let _listener = std::os::unix::net::UnixListener::bind(&real_sock).unwrap();
        let ok_res = verify_and_resolve_peer_socket(borrowed, "cuinterpose-8.sock", &real_sock);
        let resolved = ok_res.unwrap();
        assert!(resolved.to_string_lossy().contains("cuinterpose-8.sock"));

        let sym_sock = real_dir.join("cuinterpose-9.sock");
        std::os::unix::fs::symlink(&real_sock, &sym_sock).unwrap();
        let sym_res = verify_and_resolve_peer_socket(borrowed, "cuinterpose-9.sock", &sym_sock);
        assert!(sym_res.is_err());
    }

    #[test]
    fn coordinator_set_non_dumpable_clears_dumpable_flag() {
        set_non_dumpable().unwrap();
        let dumpable = unsafe { libc::prctl(libc::PR_GET_DUMPABLE, 0, 0, 0, 0) };
        assert_eq!(dumpable, 0);
        let _ = unsafe { libc::prctl(libc::PR_SET_DUMPABLE, 1, 0, 0, 0) };
    }

    #[test]
    fn active_carrier_peers_excludes_zero_byte_cpu_helpers() {
        assert_eq!(count_active_carrier_peers(&[]), 1);
        assert_eq!(count_active_carrier_peers(&[0, 0, 0, 0]), 1);
        assert_eq!(count_active_carrier_peers(&[4096, 0, 0, 0]), 1);
        assert_eq!(count_active_carrier_peers(&[4096, 0, 8192, 0, 4096]), 3);
        assert_eq!(count_active_carrier_peers(&[1024; 8]), 8);
    }
}
