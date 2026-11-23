// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES.
// Modifications Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

//! Peer FD requests use a separate worker from serialized CUDA control so imports can
//! continue while a control operation waits. A full queue rejects requests before
//! mutation, and operations are never retried.

use crate::error::{Error, Result};
use crate::memory::{checkpoint, host_carrier::SidecarIoWorker};
use crate::runtime as state;
use cuinterpose_protocol::{self as protocol, NamespacePid, Operation, Request, Response};
use rustix::event::{PollFd, PollFlags, poll};
use rustix::net::{AddressFamily, SocketAddrUnix, SocketFlags, SocketType, socket_with};
use std::os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt};
use std::os::unix::net::{UnixListener, UnixStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::mpsc::{self, TrySendError};

// Allow one running control operation and at most eight waiting connections. Peer
// exports bypass this queue because importers can wait for each other.
const CONTROL_QUEUE_CAPACITY: usize = 8;

enum ControlRequest {
    BeginCheckpoint {
        uploader_reserve_mib: Option<u64>,
    },
    Inspect,
    PauseHooks,
    ResumeHooks,
    Execute(Operation),
    SaveAllocations(Vec<protocol::AllocationOwner>),
    SaveSidecarAllocations {
        owners: Vec<protocol::AllocationOwner>,
        file: std::fs::File,
        watermark: Option<std::fs::File>,
        uploader_reserve_mib: Option<u64>,
        active_peers: Option<u32>,
    },
    LoadSidecarAllocations {
        file: std::fs::File,
        punch_holes: bool,
        active_peers: Option<u32>,
    },
}

/// Workers cannot handle requests until they receive the listener. Dropping this owner
/// cancels them without joining because the caller may hold the loader lock needed for
/// a worker's Rust TLS startup or cleanup.
pub struct PreparedWorkers {
    activation: mpsc::SyncSender<UnixListener>,
    // Owned after bind succeeds and until the worker receives the listener.
    listener: Option<UnixListener>,
    sidecar_io: Option<SidecarIoWorker>,
    control_tid: Option<Arc<AtomicU32>>,
    peer_tid: Option<Arc<AtomicU32>>,
}

impl PreparedWorkers {
    pub fn prepare(namespace_pid: NamespacePid) -> Result<Option<Self>> {
        let sidecar_io = SidecarIoWorker::spawn()?;
        let (sender, receiver) =
            mpsc::sync_channel::<(UnixStream, ControlRequest)>(CONTROL_QUEUE_CAPACITY);
        let (activation, parked) = mpsc::sync_channel::<UnixListener>(1);
        let control_tid = Arc::new(AtomicU32::new(0));
        let control_tid_worker = Arc::clone(&control_tid);
        let _worker = std::thread::Builder::new()
            .name("cuinterpose-control".into())
            .spawn(move || {
                control_tid_worker.store(super::current_tid(), Ordering::Release);
                // Prime glibc thread-local tcache/arena and libcuda TLS while zero
                // application threads are stopped.
                std::hint::black_box(vec![0u8; 64]);
                let _ = crate::driver::context();
                while let Ok((socket, request)) = receiver.recv() {
                    if !super::RUNTIME_FAILED.load(Ordering::Acquire) {
                        let _ = serve(socket, request, namespace_pid);
                    }
                }
            })
            .map_err(|error| Error::io("start control worker", error))?;
        if state::published() {
            return Ok(None);
        }
        let peer_tid = Arc::new(AtomicU32::new(0));
        let peer_tid_worker = Arc::clone(&peer_tid);
        let started = std::thread::Builder::new()
            .name("cuinterpose-peer".into())
            .spawn(move || {
                peer_tid_worker.store(super::current_tid(), Ordering::Release);
                std::hint::black_box(vec![0u8; 64]);
                let Ok(listener) = parked.recv() else {
                    return;
                };
                loop {
                    let mut events = [PollFd::new(&listener, PollFlags::IN)];
                    match poll(&mut events, None) {
                        Err(rustix::io::Errno::INTR) => continue,
                        Err(rustix::io::Errno::NOMEM) => {
                            std::thread::sleep(std::time::Duration::from_millis(50));
                            continue;
                        }
                        Ok(_) if events[0].revents() == PollFlags::IN => {}
                        Err(error) => {
                            eprintln!("cuinterpose: listener poll failed: {error}");
                            super::mark_runtime_failed();
                            break;
                        }
                        Ok(_) => {
                            eprintln!(
                                "cuinterpose: unexpected listener poll events: {:?}",
                                events[0].revents()
                            );
                            super::mark_runtime_failed();
                            break;
                        }
                    }
                    let socket = match listener.accept() {
                        Ok((socket, _)) => socket,
                        Err(error)
                            if matches!(
                                error.kind(),
                                std::io::ErrorKind::Interrupted
                                    | std::io::ErrorKind::WouldBlock
                                    | std::io::ErrorKind::ConnectionAborted
                            ) =>
                        {
                            continue;
                        }
                        Err(error)
                            if matches!(
                                error.raw_os_error(),
                                Some(libc::EMFILE | libc::ENFILE | libc::ENOBUFS | libc::ENOMEM)
                            ) =>
                        {
                            // A queued connection stays readable while resources are exhausted.
                            std::thread::sleep(std::time::Duration::from_millis(50));
                            continue;
                        }
                        Err(error) => {
                            eprintln!("cuinterpose: listener accept failed: {error}");
                            super::mark_runtime_failed();
                            break;
                        }
                    };
                    if !super::RUNTIME_FAILED.load(Ordering::Acquire) {
                        let _ = dispatch(socket, namespace_pid, &sender);
                    }
                }
            });
        if let Err(error) = started {
            // If thread creation fails, dropping the closure closes the only
            // control-queue sender.
            return Err(Error::io("start peer worker", error));
        }
        Ok(Some(Self {
            activation,
            listener: None,
            sidecar_io: Some(sidecar_io),
            control_tid: Some(control_tid),
            peer_tid: Some(peer_tid),
        }))
    }

    pub(super) fn take_sidecar_io(&mut self) -> Option<SidecarIoWorker> {
        self.sidecar_io.take()
    }

    pub(super) fn take_worker_tids(&mut self) -> (Option<Arc<AtomicU32>>, Option<Arc<AtomicU32>>) {
        (self.control_tid.take(), self.peer_tid.take())
    }

    /// Because the caller holds the runtime installation lock, this method must not
    /// spawn threads, block on channels, format values, or call callbacks. The pinned
    /// Rust standard library uses futexes and non-Drop TLS here. The workload supplies
    /// glibc and its loader. Preparation primes backend TLS, the channel is preallocated,
    /// and eager ELF binding resolves libc symbols before these calls run.
    pub fn activate(&mut self, endpoint: &str) -> Result<()> {
        self.listener =
            Some(bind_listener(endpoint).map_err(|error| Error::io("bind control socket", error))?);
        let listener = self.listener.as_ref().unwrap();
        // The socket cannot accept connections before listen, so its permissions can be
        // restricted first without changing the application's process umask.
        std::fs::set_permissions(endpoint, std::fs::Permissions::from_mode(0o600))
            .map_err(|error| Error::io("set control socket permissions", error))?;
        rustix::net::listen(listener, libc::SOMAXCONN)
            .map_err(|error| Error::io("listen on control socket", error))?;
        match self.activation.try_send(self.listener.take().unwrap()) {
            Ok(()) => Ok(()),
            Err(TrySendError::Full(listener) | TrySendError::Disconnected(listener)) => {
                self.listener = Some(listener);
                Err(Error::Startup("control listener handoff failed"))
            }
        }
    }

    pub fn cleanup(&mut self, endpoint: &str) {
        // This owner cleans up only successfully bound endpoints that were not
        // published, with cleanup kept outside the installation lock.
        if let Some(listener) = self.listener.take() {
            drop(listener);
            let _ = std::fs::remove_file(endpoint);
        }
    }
}

fn bind_listener(endpoint: &str) -> std::io::Result<UnixListener> {
    let address = SocketAddrUnix::new(endpoint)?;
    let listener = socket_with(
        AddressFamily::UNIX,
        SocketType::STREAM,
        SocketFlags::NONBLOCK | SocketFlags::CLOEXEC,
        None,
    )?;
    let error = match rustix::net::bind(&listener, &address) {
        Ok(()) => return Ok(listener.into()),
        Err(error @ rustix::io::Errno::ADDRINUSE) => std::io::Error::from(error),
        Err(error) => return Err(error.into()),
    };
    // Exec closes the listener but leaves its path, so a later installer may need to
    // remove a stale endpoint. Only the installer holding INSTALL_LOCK may do this,
    // after checking for a healthy runtime and only for this PID's endpoint. Other PID
    // namespaces must use different names.
    let previous = std::fs::symlink_metadata(endpoint)?;
    let uid = unsafe { libc::geteuid() };
    if !previous.file_type().is_socket() || previous.uid() != uid {
        return Err(error);
    }
    let probe = socket_with(
        AddressFamily::UNIX,
        SocketType::STREAM,
        SocketFlags::NONBLOCK | SocketFlags::CLOEXEC,
        None,
    )?;
    // No polling or protocol exchange can run under the installation lock. A full
    // backlog (EAGAIN), an active listener, or an ambiguous error does not establish
    // that the endpoint is stale, so its path must be preserved.
    if rustix::net::connect(&probe, &address) != Err(rustix::io::Errno::CONNREFUSED) {
        return Err(error);
    }
    let current = std::fs::symlink_metadata(endpoint)?;
    if current.dev() != previous.dev()
        || current.ino() != previous.ino()
        || !current.file_type().is_socket()
        || current.uid() != uid
    {
        return Err(error);
    }
    // The identity check and unlink are not atomic. INSTALL_LOCK serializes only
    // this process, so another process must not replace this PID-owned endpoint
    // between the check and removal.
    std::fs::remove_file(endpoint)?;
    rustix::net::bind(&listener, &address)?;
    Ok(listener.into())
}

const fn peer_uid_authorized(peer_uid: libc::uid_t, effective_uid: libc::uid_t) -> bool {
    peer_uid == 0 || peer_uid == effective_uid
}

fn peer_is_authorized(socket: &UnixStream) -> std::io::Result<bool> {
    use std::os::fd::AsRawFd;
    let mut cred = libc::ucred {
        pid: 0,
        uid: u32::MAX,
        gid: u32::MAX,
    };
    let mut len = size_of::<libc::ucred>() as libc::socklen_t;
    let rc = unsafe {
        libc::getsockopt(
            socket.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_PEERCRED,
            (&raw mut cred).cast(),
            &raw mut len,
        )
    };
    if rc != 0 {
        return Err(std::io::Error::last_os_error());
    }
    if len as usize != size_of::<libc::ucred>() {
        return Ok(false);
    }
    Ok(peer_uid_authorized(cred.uid, unsafe { libc::geteuid() }))
}

fn validate_carrier_file(file: &std::fs::File, expected_bytes: Option<u64>) -> bool {
    let Ok(meta) = file.metadata() else {
        return false;
    };
    meta.file_type().is_file()
        && meta.len() <= protocol::MAX_CARRIER_BYTES
        && expected_bytes.is_none_or(|expected| meta.len() == expected)
}

fn validate_watermark_file(file: &std::fs::File) -> bool {
    let Ok(meta) = file.metadata() else {
        return false;
    };
    meta.file_type().is_file() && meta.len() <= protocol::MAX_WATERMARK_BYTES
}

fn dispatch(
    socket: UnixStream,
    namespace_pid: NamespacePid,
    sender: &mpsc::SyncSender<(UnixStream, ControlRequest)>,
) -> protocol::Result<()> {
    // The timeout applies to each socket read rather than the whole header, so a slow
    // peer can delay acceptance. Classification never waits for ProcessState or
    // lifecycle CUDA calls.
    let timeout = Some(cuinterpose_protocol::control_timeout());
    socket.set_read_timeout(timeout)?;
    socket.set_write_timeout(timeout)?;
    if !peer_is_authorized(&socket)? {
        return refuse(
            &socket,
            namespace_pid,
            "unauthorized cuinterpose control peer",
        );
    }
    let (request, [descriptor, watermark]): (Request, _) = protocol::receive_fds(&socket, 2)?;
    let mut carrier_file = descriptor.map(std::fs::File::from);
    let mut watermark_file = watermark.map(std::fs::File::from);
    let addressed = match &request {
        Request::BeginCheckpoint {
            namespace_pid: target,
            ..
        }
        | Request::Inspect {
            namespace_pid: target,
        }
        | Request::PauseHooks {
            namespace_pid: target,
        }
        | Request::ResumeHooks {
            namespace_pid: target,
        }
        | Request::Execute {
            namespace_pid: target,
            ..
        }
        | Request::SaveAllocations {
            namespace_pid: target,
            ..
        }
        | Request::SaveSidecarAllocations {
            namespace_pid: target,
            ..
        }
        | Request::LoadSidecarAllocations {
            namespace_pid: target,
            ..
        }
        | Request::Export {
            namespace_pid: target,
            ..
        } => *target == namespace_pid,
    };
    let fds_valid = match &request {
        Request::SaveSidecarAllocations { .. } => {
            carrier_file
                .as_ref()
                .is_some_and(|f| validate_carrier_file(f, None))
                && watermark_file.as_ref().is_none_or(validate_watermark_file)
        }
        Request::LoadSidecarAllocations { expected_bytes, .. } => {
            watermark_file.is_none()
                && carrier_file
                    .as_ref()
                    .is_some_and(|f| validate_carrier_file(f, *expected_bytes))
        }
        _ => carrier_file.is_none() && watermark_file.is_none(),
    };
    if !addressed || !fds_valid {
        drop(carrier_file);
        drop(watermark_file);
        return refuse(
            &socket,
            namespace_pid,
            "invalid cuinterpose control request",
        );
    }
    let request = match request {
        Request::BeginCheckpoint {
            uploader_reserve_mib,
            ..
        } => ControlRequest::BeginCheckpoint {
            uploader_reserve_mib,
        },
        Request::Inspect { .. } => ControlRequest::Inspect,
        Request::PauseHooks { .. } => ControlRequest::PauseHooks,
        Request::ResumeHooks { .. } => ControlRequest::ResumeHooks,
        Request::Execute { operation, .. } => ControlRequest::Execute(operation),
        Request::SaveAllocations { owners, .. } => ControlRequest::SaveAllocations(owners),
        Request::SaveSidecarAllocations {
            owners,
            uploader_reserve_mib,
            active_peers,
            ..
        } => ControlRequest::SaveSidecarAllocations {
            owners,
            file: carrier_file.take().expect("checked sidecar descriptor"),
            watermark: watermark_file.take(),
            uploader_reserve_mib,
            active_peers,
        },
        Request::LoadSidecarAllocations {
            punch_holes,
            active_peers,
            ..
        } => ControlRequest::LoadSidecarAllocations {
            file: carrier_file.take().expect("checked sidecar descriptor"),
            punch_holes,
            active_peers,
        },
        Request::Export { allocation, .. } => {
            if super::RUNTIME_FAILED.load(Ordering::Acquire) {
                return refuse(&socket, namespace_pid, "cuinterpose state failed");
            }
            let cache = match state::export_cache() {
                Ok(cache) => cache,
                Err(_) => {
                    return refuse(&socket, namespace_pid, "creator resource is unavailable");
                }
            };
            return cache.send(&socket, namespace_pid, &allocation);
        }
    };
    match sender.try_send((socket, request)) {
        Ok(()) => Ok(()),
        Err(error) => {
            let ((socket, _), message) = match error {
                TrySendError::Full(request) => {
                    (request, "control queue full; refused without mutation")
                }
                TrySendError::Disconnected(request) => (
                    request,
                    "control worker unavailable; refused without mutation",
                ),
            };
            refuse(&socket, namespace_pid, message)
        }
    }
}

fn refuse(socket: &UnixStream, namespace_pid: NamespacePid, message: &str) -> protocol::Result<()> {
    protocol::send(
        socket,
        &Response {
            namespace_pid,
            result: Err(message.into()),
        },
        None,
    )
}

fn serve(
    socket: UnixStream,
    request: ControlRequest,
    namespace_pid: NamespacePid,
) -> protocol::Result<()> {
    let load = matches!(
        request,
        ControlRequest::Execute(Operation::LoadAllocations)
            | ControlRequest::LoadSidecarAllocations { .. }
    );
    let outcome = match request {
        ControlRequest::BeginCheckpoint {
            uploader_reserve_mib,
        } => checkpoint::ControlOutcome::Reply(checkpoint::begin_with_uploader_reserve(
            uploader_reserve_mib,
        )),
        ControlRequest::Inspect => checkpoint::ControlOutcome::Reply(checkpoint::inspect()),
        ControlRequest::PauseHooks => checkpoint::ControlOutcome::Reply(checkpoint::pause_hooks()),
        ControlRequest::ResumeHooks => {
            checkpoint::ControlOutcome::Reply(checkpoint::resume_hooks())
        }
        ControlRequest::Execute(operation) => checkpoint::execute(operation),
        ControlRequest::SaveAllocations(owners) => checkpoint::save_allocations(&owners),
        ControlRequest::SaveSidecarAllocations {
            owners,
            file,
            watermark,
            uploader_reserve_mib,
            active_peers,
        } => checkpoint::save_sidecar_allocations(
            &owners,
            file,
            watermark,
            uploader_reserve_mib,
            active_peers,
        ),
        ControlRequest::LoadSidecarAllocations {
            file,
            punch_holes,
            active_peers,
        } => checkpoint::load_sidecar_allocations(file, punch_holes, active_peers),
    };
    let (result, fatal) = match outcome {
        checkpoint::ControlOutcome::Reply(result) => (result, false),
        checkpoint::ControlOutcome::Fatal(message) => (Err(message), true),
    };
    let loaded = load && result.is_ok();
    let send_result = protocol::send(
        &socket,
        &Response {
            namespace_pid,
            result,
        },
        None,
    );
    if fatal {
        drop(socket);
        std::process::abort();
    }
    if let Err(error) = send_result {
        if loaded {
            // Loading has advanced the phase, so a retry cannot acknowledge the carrier.
            eprintln!("cuinterpose: cannot send successful LoadAllocations reply: {error}");
            std::process::abort();
        }
        return Err(error);
    }
    if loaded {
        checkpoint::load_acknowledged();
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn disconnected_activation_retains_listener_for_unlocked_cleanup() {
        let directory =
            std::env::temp_dir().join(format!("cuinterpose-activation-{}", std::process::id()));
        std::fs::create_dir(&directory).unwrap();
        let endpoint = directory.join("control.sock");
        let endpoint = endpoint.to_str().unwrap();
        let (activation, receiver) = mpsc::sync_channel(1);
        drop(receiver);
        let mut workers = PreparedWorkers {
            activation,
            listener: None,
            sidecar_io: None,
            control_tid: None,
            peer_tid: None,
        };
        assert!(workers.activate(endpoint).is_err());
        assert!(workers.listener.is_some());
        workers.cleanup(endpoint);
        assert!(!std::path::Path::new(endpoint).exists());
        assert!(workers.listener.is_none());
        std::fs::remove_dir(directory).unwrap();
    }

    #[test]
    fn carrier_and_watermark_validation_require_regular_bounded_files() {
        use std::io::Write;
        use std::os::fd::OwnedFd;

        let path =
            std::env::temp_dir().join(format!("cuinterpose-carrier-val-{}", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let mut reg = std::fs::OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        reg.write_all(&[0x42u8; 128]).unwrap();
        assert!(validate_carrier_file(&reg, None));
        assert!(validate_carrier_file(&reg, Some(128)));
        assert!(!validate_carrier_file(&reg, Some(64)));
        assert!(validate_watermark_file(&reg));
        drop(reg);
        let _ = std::fs::remove_file(&path);

        let (sock_a, _sock_b) = UnixStream::pair().unwrap();
        let sock_file = std::fs::File::from(OwnedFd::from(sock_a));
        assert!(!validate_carrier_file(&sock_file, None));
        assert!(!validate_watermark_file(&sock_file));

        let dev_null = std::fs::File::open("/dev/null").unwrap();
        assert!(!validate_carrier_file(&dev_null, None));
        assert!(!validate_watermark_file(&dev_null));
    }

    #[test]
    fn peer_cred_authorization_allows_root_and_effective_uid_only() {
        assert!(peer_uid_authorized(0, 1000));
        assert!(peer_uid_authorized(1000, 1000));
        assert!(!peer_uid_authorized(1001, 1000));
        assert!(!peer_uid_authorized(u32::MAX, 1000));
        let (a, _b) = UnixStream::pair().unwrap();
        assert!(peer_is_authorized(&a).unwrap());
    }

    #[test]
    fn unix_socket_roundtrip_populates_dynamic_and_effective_peer_count() {
        use crate::memory::host_carrier::dynamic_and_effective_local_peer_count_for_test;
        use cuinterpose_protocol::Reply;
        use std::os::fd::{AsFd, OwnedFd};
        use std::time::Duration;

        let dir = std::env::temp_dir().join(format!("cuinterpose-sock-rt-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let pid = unsafe { libc::fork() };
        assert!(pid >= 0, "fork failed");
        if pid == 0 {
            // Configure a misconfigured LOCAL_WORLD_SIZE=2 (< active_peers) inside the child
            // to prove end-to-end Unix socket SaveSidecarAllocations & LoadSidecarAllocations
            // populate DYNAMIC_PEER_COUNT and enforce max(explicit, dynamic_peers) up to 64!
            // SAFETY: single-threaded right after fork before spawning runtime workers.
            unsafe {
                std::env::set_var("CUINTERPOSE_SOCKET_DIR", &dir);
                std::env::set_var("LOCAL_WORLD_SIZE", "2");
            }
            let child_pid = unsafe { libc::getpid() } as u32;
            let sock_path = match crate::runtime::install_test_runtime_without_driver() {
                Ok(p) => p,
                Err(_) => unsafe { libc::_exit(2) },
            };

            let send_req = |req: &Request, fds: &[OwnedFd]| -> Reply {
                let conn = protocol::connect(&sock_path, Duration::from_secs(5)).unwrap();
                conn.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
                conn.set_write_timeout(Some(Duration::from_secs(5)))
                    .unwrap();
                let borrowed: Vec<_> = fds.iter().map(AsFd::as_fd).collect();
                protocol::send_fds(&conn, req, &borrowed).unwrap();
                let (resp, extra_fd): (Response, _) = protocol::receive(&conn).unwrap();
                assert!(extra_fd.is_none());
                assert_eq!(resp.namespace_pid, child_pid);
                resp.result.unwrap()
            };

            assert!(matches!(
                send_req(
                    &Request::BeginCheckpoint {
                        namespace_pid: child_pid,
                        uploader_reserve_mib: Some(2048),
                    },
                    &[],
                ),
                Reply::Inspection { .. }
            ));
            assert!(matches!(
                send_req(
                    &Request::Execute {
                        namespace_pid: child_pid,
                        operation: Operation::PrepareMulticast,
                    },
                    &[],
                ),
                Reply::Completed {
                    operation: Operation::PrepareMulticast,
                    ..
                }
            ));

            let carrier_file = std::fs::OpenOptions::new()
                .create(true)
                .truncate(true)
                .read(true)
                .write(true)
                .open(dir.join("carrier.bin"))
                .unwrap();
            let wm_file = std::fs::OpenOptions::new()
                .create(true)
                .truncate(true)
                .read(true)
                .write(true)
                .open(dir.join("carrier.bin.wm"))
                .unwrap();
            assert!(matches!(
                send_req(
                    &Request::SaveSidecarAllocations {
                        namespace_pid: child_pid,
                        owners: Vec::new(),
                        uploader_reserve_mib: Some(2048),
                        active_peers: Some(8),
                    },
                    &[OwnedFd::from(carrier_file), OwnedFd::from(wm_file)],
                ),
                Reply::Completed {
                    operation: Operation::SaveAllocations,
                    ..
                }
            ));
            assert_eq!(dynamic_and_effective_local_peer_count_for_test(), (8, 8));

            assert!(matches!(
                send_req(
                    &Request::Execute {
                        namespace_pid: child_pid,
                        operation: Operation::PrepareUnicast,
                    },
                    &[],
                ),
                Reply::Completed {
                    operation: Operation::PrepareUnicast,
                    ..
                }
            ));

            let load_file = std::fs::OpenOptions::new()
                .read(true)
                .open(dir.join("carrier.bin"))
                .unwrap();
            assert!(matches!(
                send_req(
                    &Request::LoadSidecarAllocations {
                        namespace_pid: child_pid,
                        punch_holes: false,
                        expected_bytes: Some(0),
                        active_peers: Some(32),
                    },
                    &[OwnedFd::from(load_file)],
                ),
                Reply::Completed {
                    operation: Operation::LoadAllocations,
                    ..
                }
            ));
            assert_eq!(dynamic_and_effective_local_peer_count_for_test(), (32, 32));
            unsafe { libc::_exit(0) };
        }

        let mut status: libc::c_int = 0;
        let waited = unsafe { libc::waitpid(pid, &mut status, 0) };
        let _ = std::fs::remove_dir_all(&dir);
        assert_eq!(waited, pid);
        assert!(
            libc::WIFEXITED(status) && libc::WEXITSTATUS(status) == 0,
            "child failed with status {status:#x}"
        );
    }
}
