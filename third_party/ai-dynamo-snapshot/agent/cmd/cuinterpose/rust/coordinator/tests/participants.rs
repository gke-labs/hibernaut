// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES.
// Modifications Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

//! Run the coordinator against scripted participants on real Unix sockets.

#[path = "../src/test_records.rs"]
mod test_records;

use cuinterpose_protocol::{
    self as protocol, AllocationOwner, AllocationReference, Manifest, NamespacePid, Operation,
    Record, Reply, Request, Response,
};
use rustix::event::{PollFd, PollFlags, Timespec, poll};
use rustix::io::FdFlags;
use std::collections::BTreeMap;
use std::fs::File;
use std::io::{Read, Write};
use std::os::fd::{FromRawFd, OwnedFd, RawFd};
use std::os::unix::net::{UnixListener, UnixStream};
use std::os::unix::process::CommandExt;
use std::path::PathBuf;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::time::{Duration, Instant};
use test_records::{A, A2, allocation, mapping, shared, with};

const BINARY: &str = env!("CARGO_BIN_EXE_cuinterpose-coordinator");
const PREPARE: [Operation; 3] = [
    Operation::PrepareMulticast,
    Operation::SaveAllocations,
    Operation::PrepareUnicast,
];
const RESTORE: [Operation; 6] = [
    Operation::LoadAllocations,
    Operation::RestoreUnicast,
    Operation::RestoreMulticastCreators,
    Operation::RestoreMulticastImporters,
    Operation::RestoreMulticastDevices,
    Operation::RestoreMulticastBindings,
];

/// Bounds every wait that correct code ends promptly, including the coordinator's control
/// and carrier timeouts, only so that a hang fails instead of stalling the suite. No test
/// waits for it to expire. `finish` waits twice as long, so a coordinator stuck on an
/// unexpected request exits first and the harness reports its diagnostics.
const HANG_TIMEOUT: Duration = Duration::from_secs(60);

/// The agent passes the mount namespace, binary, and root descriptors before the
/// checkpoint directory, so the coordinator inherits the directory as descriptor 6.
const CHECKPOINT_FD: RawFd = 6;

/// SaveAllocations owners expected by participants 1 and 2.
type Owners = [Vec<AllocationOwner>; 2];

/// Record requests, whose names appear in coordinator diagnostics.
#[derive(Clone, Copy, Debug)]
enum RecordRequest {
    Inspect,
    BeginCheckpoint,
}

impl RecordRequest {
    fn request(self, namespace_pid: NamespacePid) -> Request {
        match self {
            Self::Inspect => Request::Inspect { namespace_pid },
            Self::BeginCheckpoint => Request::BeginCheckpoint {
                namespace_pid,
                uploader_reserve_mib: None,
            },
        }
    }
}

fn inspection(records: Vec<Record>) -> Result<Reply, String> {
    Ok(Reply::Inspection {
        records,
        worker_tids: Vec::new(),
    })
}

fn completed(operation: Operation, bytes: u64) -> Result<Reply, String> {
    Ok(Reply::Completed { operation, bytes })
}

fn owner(owner_pid: NamespacePid, allocation: AllocationReference) -> AllocationOwner {
    AllocationOwner {
        allocation,
        owner_pid,
    }
}

fn reply(connection: UnixStream, namespace_pid: NamespacePid, result: Result<Reply, String>) {
    let response = Response {
        namespace_pid,
        result,
    };
    protocol::send(&connection, &response, None).unwrap();
}

/// Pass `directory` to the coordinator as descriptor `CHECKPOINT_FD` and return the path
/// that names it there, as the agent does.
fn inherit(command: &mut Command, directory: &OwnedFd) -> PathBuf {
    let directory = directory.try_clone().unwrap();
    let duplicate = move || {
        // SAFETY: `target` only names the descriptor that dup2 replaces. It is forgotten,
        // so it never closes anything.
        let mut target = unsafe { OwnedFd::from_raw_fd(CHECKPOINT_FD) };
        // The coordinator inherits the descriptor only without close-on-exec. dup2 does
        // not clear it if `directory` already has this number.
        let result = rustix::io::dup2(&directory, &mut target)
            .and_then(|()| rustix::io::fcntl_setfd(&target, FdFlags::empty()));
        std::mem::forget(target);
        result.map_err(Into::into)
    };
    // SAFETY: The child calls only dup2 and fcntl, which are async-signal-safe, between
    // fork and exec.
    unsafe { command.pre_exec(duplicate) };
    PathBuf::from(format!("/proc/self/fd/{CHECKPOINT_FD}"))
}

/// Coordinator process, killed on drop. A panic before `finish` returns also prints its stderr.
struct Coordinator(Child);

impl Coordinator {
    fn spawn(command: &mut Command, carrier_timeout: Duration) -> Self {
        let timeout = HANG_TIMEOUT.as_secs().to_string();
        let carrier_timeout = carrier_timeout.as_secs().to_string();
        Self(
            command
                .env("SNAPSHOT_CONTROL_TIMEOUT_SECONDS", &timeout)
                .env("SNAPSHOT_CARRIER_TIMEOUT_SECONDS", &carrier_timeout)
                .stdout(Stdio::null())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap(),
        )
    }

    /// Wait for exit and return the exit status and stderr.
    fn finish(&mut self) -> (ExitStatus, String) {
        let deadline = Instant::now() + 2 * HANG_TIMEOUT;
        let status = loop {
            if let Some(status) = self.0.try_wait().unwrap() {
                break status;
            }
            assert!(Instant::now() < deadline, "coordinator did not exit");
            std::thread::sleep(Duration::from_millis(10));
        };
        let mut stderr = String::new();
        let mut pipe = self.0.stderr.take().unwrap();
        pipe.read_to_string(&mut stderr).unwrap();
        (status, stderr)
    }
}

impl Drop for Coordinator {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
        if std::thread::panicking()
            && let Some(mut pipe) = self.0.stderr.take()
        {
            let mut stderr = String::new();
            let _ = pipe.read_to_string(&mut stderr);
            eprintln!("coordinator stderr:\n{stderr}");
        }
    }
}

/// Participants 1 and 2 listen in a private socket directory and answer as scripted.
struct Harness {
    directory: tempfile::TempDir,
    state: PathBuf,
    listeners: BTreeMap<NamespacePid, UnixListener>,
    /// If set, coordinators reach the state's directory through this inherited descriptor
    /// instead of its path.
    inherited: Option<OwnedFd>,
    /// The coordinator's wait for a SaveAllocations or LoadAllocations reply.
    carrier_timeout: Duration,
}

impl Harness {
    fn new() -> Self {
        let directory = tempfile::tempdir().unwrap();
        let state = directory.path().join("cuinterpose.state");
        let listeners = [1, 2]
            .into_iter()
            .map(|pid| {
                let endpoint = protocol::socket_path(directory.path(), pid);
                (pid, UnixListener::bind(endpoint).unwrap())
            })
            .collect();
        Self {
            directory,
            state,
            listeners,
            inherited: None,
            carrier_timeout: HANG_TIMEOUT,
        }
    }

    fn endpoint(&self, pid: NamespacePid) -> PathBuf {
        protocol::socket_path(self.directory.path(), pid)
    }

    fn participant(&self, pid: NamespacePid) -> String {
        format!("participant {pid} ({})", self.endpoint(pid).display())
    }

    fn assert_no_request(&self, message: &str, timeout: Duration) {
        let mut listeners: Vec<_> = self
            .listeners
            .values()
            .map(|listener| PollFd::new(listener, PollFlags::IN))
            .collect();
        let pending = poll(&mut listeners, Some(&Timespec::try_from(timeout).unwrap())).unwrap();
        assert_eq!(pending, 0, "{message}");
    }

    /// Run one action, which must succeed or fail with every diagnostic in `errors`.
    fn coordinator(&self, mode: &str, errors: &[&str], script: impl FnOnce(&mut Child)) {
        let mut command = Command::new(BINARY);
        command
            .args([mode, "--socket-dir"])
            .arg(self.directory.path())
            .args(["--process", "1", "--process", "2"]);
        if mode != "--inspect" {
            let checkpoint_dir = match &self.inherited {
                Some(directory) => inherit(&mut command, directory),
                None => self.state.parent().unwrap().to_owned(),
            };
            command.arg("--checkpoint-dir").arg(checkpoint_dir);
        }
        // The coordinator runs in the workload's root, where TMPDIR may be missing or on
        // another filesystem, so publication must create its temporary file in the
        // checkpoint directory.
        command.env("TMPDIR", self.directory.path().join("missing"));
        let had_state = self.state.exists();
        let mut coordinator = Coordinator::spawn(&mut command, self.carrier_timeout);
        script(&mut coordinator.0);
        let (status, stderr) = coordinator.finish();
        // The coordinator has exited, so a retry or a later phase would already be queued.
        let unexpected = format!("request after the coordinator exited: {stderr}");
        self.assert_no_request(&unexpected, Duration::ZERO);
        if errors.is_empty() {
            assert!(status.success(), "{stderr}");
            return;
        }
        assert!(!status.success(), "{stderr}");
        for error in errors {
            assert!(stderr.contains(error), "{error:?} not in {stderr:?}");
        }
        if mode == "--prepare" {
            assert_eq!(
                self.state.exists(),
                had_state,
                "failed preparation changed state"
            );
        }
    }

    /// Accept participant `pid`'s next connection and check its request and descriptors.
    fn request_fds(
        &self,
        pid: NamespacePid,
        expected: Request,
        max_fds: usize,
    ) -> (UnixStream, [Option<OwnedFd>; 2]) {
        let timeout = HANG_TIMEOUT;
        let listener = &self.listeners[&pid];
        let mut pending = [PollFd::new(listener, PollFlags::IN)];
        let ready = poll(&mut pending, Some(&Timespec::try_from(timeout).unwrap())).unwrap();
        assert_eq!(ready, 1, "no {expected:?} request for {pid}");
        let (connection, _) = listener.accept().unwrap();
        connection.set_read_timeout(Some(timeout)).unwrap();
        connection.set_write_timeout(Some(timeout)).unwrap();
        let (request, fds): (Request, _) = protocol::receive_fds(&connection, max_fds).unwrap();
        // Request has no PartialEq, and its derived Debug output shows every field.
        assert_eq!(format!("{request:?}"), format!("{expected:?}"));
        (connection, fds)
    }

    /// Accept participant `pid`'s next connection and check its request and descriptor.
    fn request_fd(&self, pid: NamespacePid, expected: Request) -> (UnixStream, Option<OwnedFd>) {
        let (connection, [fd, _]) = self.request_fds(pid, expected, 1);
        (connection, fd)
    }

    fn request(&self, pid: NamespacePid, expected: Request) -> UnixStream {
        let (connection, fd) = self.request_fd(pid, expected);
        assert!(fd.is_none(), "unexpected descriptor for participant {pid}");
        connection
    }

    fn execute(
        &self,
        pid: NamespacePid,
        operation: Operation,
        owners: Vec<AllocationOwner>,
    ) -> UnixStream {
        self.execute_carrier(pid, operation, 0, owners)
    }

    fn execute_carrier(
        &self,
        pid: NamespacePid,
        operation: Operation,
        expected_bytes: u64,
        owners: Vec<AllocationOwner>,
    ) -> UnixStream {
        self.execute_carrier_peers(pid, operation, expected_bytes, owners, 1)
    }

    fn execute_carrier_peers(
        &self,
        pid: NamespacePid,
        operation: Operation,
        expected_bytes: u64,
        owners: Vec<AllocationOwner>,
        active_peers: u32,
    ) -> UnixStream {
        use std::os::unix::fs::FileExt;
        let namespace_pid = pid;
        if operation == Operation::SaveAllocations && expected_bytes > 0 {
            let (connection, [fd, wm_fd]) = self.request_fds(
                pid,
                Request::SaveSidecarAllocations {
                    namespace_pid,
                    owners,
                    uploader_reserve_mib: None,
                    active_peers: Some(active_peers),
                },
                2,
            );
            let mut file = File::from(fd.expect("expected sidecar FD for SaveSidecarAllocations"));
            let wm_file =
                File::from(wm_fd.expect("expected watermark FD for SaveSidecarAllocations"));
            let mut initial_wm = [0xffu8; 8];
            wm_file.read_exact_at(&mut initial_wm, 0).unwrap();
            assert_eq!(u64::from_le_bytes(initial_wm), 0);
            file.write_all(&vec![0x5au8; expected_bytes as usize])
                .unwrap();
            wm_file
                .write_all_at(&expected_bytes.to_le_bytes(), 0)
                .unwrap();
            return connection;
        }
        if operation == Operation::SaveAllocations {
            return self.request(
                pid,
                Request::SaveAllocations {
                    namespace_pid,
                    owners,
                },
            );
        }
        if operation == Operation::LoadAllocations && expected_bytes > 0 {
            let (connection, fd) = self.request_fd(
                pid,
                Request::LoadSidecarAllocations {
                    namespace_pid,
                    punch_holes: true,
                    expected_bytes: Some(expected_bytes),
                    active_peers: Some(active_peers),
                },
            );
            let mut buf = Vec::new();
            File::from(fd.expect("expected sidecar FD for LoadSidecarAllocations"))
                .read_to_end(&mut buf)
                .unwrap();
            assert_eq!(buf.len(), expected_bytes as usize);
            return connection;
        }
        self.request(
            pid,
            Request::Execute {
                namespace_pid,
                operation,
            },
        )
    }

    /// Answer one Inspect or BeginCheckpoint request per participant, in PID order.
    fn answer(&self, kind: RecordRequest, participants: &[Vec<Record>; 2]) {
        for (pid, records) in (1..).zip(participants) {
            let connection = self.request(pid, kind.request(pid));
            reply(connection, pid, inspection(records.clone()));
        }
    }

    fn phase(&self, operation: Operation) {
        self.phase_with(operation, [0, 0], &Owners::default());
    }

    /// Complete one phase, holding participant 1's reply until participant 2 replies.
    fn phase_with(&self, operation: Operation, carrier: [u64; 2], owners: &Owners) {
        let [first, second] = owners.clone();
        let active_peers = (u32::from(carrier[0] > 0) + u32::from(carrier[1] > 0)).max(1);
        // Accepting both requests before any reply detects serial dispatch.
        let held = self.execute_carrier_peers(1, operation, carrier[0], first, active_peers);
        let other = self.execute_carrier_peers(2, operation, carrier[1], second, active_peers);
        reply(other, 2, completed(operation, carrier[1]));
        self.assert_no_request(
            "advanced before every participant replied",
            Duration::from_millis(100),
        );
        reply(held, 1, completed(operation, carrier[0]));
    }

    fn prepare(&self, participants: &[Vec<Record>; 2], owners: &Owners, saved: [u64; 2]) {
        self.coordinator("--prepare", &[], |_| {
            self.answer(RecordRequest::BeginCheckpoint, participants);
            for operation in PREPARE {
                let save = operation == Operation::SaveAllocations;
                let carrier = if save { saved } else { [0, 0] };
                self.phase_with(operation, carrier, owners);
            }
        });
    }

    /// Restore `participants`, then report `restored` when inspected again.
    fn restore(
        &self,
        participants: &[Vec<Record>; 2],
        loaded: [u64; 2],
        restored: &[Vec<Record>; 2],
        errors: &[&str],
    ) {
        self.coordinator("--restore", errors, |_| {
            self.answer(RecordRequest::Inspect, participants);
            for operation in RESTORE {
                let load = operation == Operation::LoadAllocations;
                let carrier = if load { loaded } else { [0, 0] };
                self.phase_with(operation, carrier, &Owners::default());
            }
            self.answer(RecordRequest::Inspect, restored);
        });
    }

    fn write_state(&self, participants: &[Vec<Record>; 2]) {
        let [first, second] = participants.clone();
        let manifest = Manifest::from([(1, first), (2, second)]);
        std::fs::write(&self.state, protocol::encode(&manifest).unwrap()).unwrap();
    }
}

// Command line.

#[test]
fn invalid_arguments_fail_without_contacting_participants() {
    let harness = Harness::new();
    let dir = harness.directory.path().to_str().unwrap();
    let cases: [(&[&str], &[&str]); 6] = [
        (
            &["--prepare", "--socket-dir", dir, "--process", "1"],
            &["required arguments", "--checkpoint-dir"],
        ),
        (
            &[
                "--inspect",
                "--prepare",
                "--socket-dir",
                dir,
                "--process",
                "1",
            ],
            &["cannot be used with", "--inspect", "--prepare"],
        ),
        (
            &[
                "--checkpoint-dir",
                "/tmp",
                "--socket-dir",
                dir,
                "--process",
                "1",
            ],
            &["an action is required"],
        ),
        (
            &["--inspect", "--socket-dir", "relative", "--process", "1"],
            &["--socket-dir must be an absolute path"],
        ),
        (
            &["--inspect", "--socket-dir", dir, "--process", "0"],
            &["invalid value '0'", "--process"],
        ),
        (
            &[
                "--inspect",
                "--socket-dir",
                dir,
                "--process",
                "1",
                "--process",
                "1",
            ],
            &["duplicate namespace PID"],
        ),
    ];
    for (args, errors) in cases {
        let (status, stderr) =
            Coordinator::spawn(Command::new(BINARY).args(args), HANG_TIMEOUT).finish();
        assert!(!status.success(), "{args:?}: {stderr}");
        for error in errors {
            assert!(
                stderr.contains(error),
                "{args:?}: {error:?} not in {stderr:?}"
            );
        }
        harness.assert_no_request("invalid arguments contacted a participant", Duration::ZERO);
    }
}

#[test]
fn prepare_fails_without_overwriting_existing_state_file() {
    let harness = Harness::new();
    std::fs::write(&harness.state, "previous checkpoint").unwrap();
    let error = format!("{} already exists", harness.state.display());
    harness.coordinator("--prepare", &[&error], |_| {});
    assert_eq!(
        std::fs::read(&harness.state).unwrap(),
        b"previous checkpoint"
    );
}

#[test]
fn prepare_and_restore_reach_checkpoint_directory_through_inherited_descriptor() {
    let mut harness = Harness::new();
    // Like the agent's os.Open, this opens the directory read-only and close-on-exec.
    harness.inherited = Some(File::open(harness.directory.path()).unwrap().into());
    let participants = [vec![allocation(), mapping()], vec![]];
    harness.prepare(&participants, &Owners::default(), [0, 0]);
    let published = std::fs::read(&harness.state).unwrap();
    let saved: Manifest = protocol::decode(&published).unwrap();
    assert_eq!(saved, (1..).zip(participants.clone()).collect::<Manifest>());
    harness.restore(&participants, [0, 0], &participants, &[]);
    let error = format!("/proc/self/fd/{CHECKPOINT_FD}/cuinterpose.state already exists");
    harness.coordinator("--prepare", &[&error], |_| {});
    assert_eq!(std::fs::read(&harness.state).unwrap(), published);
}

// Record requests.

#[test]
fn inspect_requests_records_from_every_participant() {
    let harness = Harness::new();
    harness.coordinator("--inspect", &[], |_| {
        let participants = [vec![shared(), mapping()], vec![shared()]];
        harness.answer(RecordRequest::Inspect, &participants);
    });
}

#[test]
fn invalid_topology_fails_inspect_and_prepare_before_any_phase() {
    let harness = Harness::new();
    let error = "participant 1: invalid mapping or mapping out of bounds";
    let participants = [
        vec![allocation(), with!(mapping(), Mapping.size = 8192)],
        vec![],
    ];
    for (mode, kind) in [
        ("--inspect", RecordRequest::Inspect),
        ("--prepare", RecordRequest::BeginCheckpoint),
    ] {
        harness.coordinator(mode, &[error], |_| harness.answer(kind, &participants));
    }
}

#[test]
fn record_request_error_or_wrong_reply_names_participant() {
    let harness = Harness::new();
    let cases = [
        (
            "--prepare",
            RecordRequest::BeginCheckpoint,
            Err("cannot freeze registry".to_owned()),
            "cannot freeze registry",
        ),
        (
            "--inspect",
            RecordRequest::Inspect,
            completed(Operation::PrepareMulticast, 0),
            "expected inspection reply, actual Completed",
        ),
    ];
    for (mode, kind, result, detail) in cases {
        let error = format!("{kind:?}: {}: {detail}", harness.participant(2));
        harness.coordinator(mode, &[&error], |_| {
            reply(harness.request(1, kind.request(1)), 1, inspection(vec![]));
            reply(harness.request(2, kind.request(2)), 2, result);
        });
    }
}

#[test]
fn missing_participant_socket_fails_with_connect_error() {
    let mut harness = Harness::new();
    harness.listeners.remove(&2);
    std::fs::remove_file(harness.endpoint(2)).unwrap();
    let request = format!(
        "{}: Inspect {{ namespace_pid: 2 }}",
        harness.endpoint(2).display()
    );
    let error = format!(
        "Inspect: {}: {request}: connect failed",
        harness.participant(2)
    );
    harness.coordinator("--inspect", &[&error], |_| {
        let connection = harness.request(1, RecordRequest::Inspect.request(1));
        reply(connection, 1, inspection(vec![]));
    });
}

// Phase dispatch.

#[test]
fn participant_refusal_in_any_phase_names_that_phase() {
    let harness = Harness::new();
    for (mode, kind, operations) in [
        ("--prepare", RecordRequest::BeginCheckpoint, &PREPARE[..]),
        ("--restore", RecordRequest::Inspect, &RESTORE[..]),
    ] {
        for (index, &operation) in operations.iter().enumerate() {
            if mode == "--restore" {
                harness.write_state(&[vec![], vec![]]);
            }
            let error = format!("{operation:?}: {}: refused", harness.participant(1));
            harness.coordinator(mode, &[&error], |_| {
                harness.answer(kind, &[vec![], vec![]]);
                for &preceding in &operations[..index] {
                    harness.phase(preceding);
                }
                let [refused, other] = [1, 2].map(|pid| harness.execute(pid, operation, vec![]));
                reply(refused, 1, Err("refused".to_owned()));
                reply(other, 2, completed(operation, 0));
            });
        }
    }
}

#[test]
fn phase_waits_for_every_participant_and_reports_each_failure_without_retry() {
    let harness = Harness::new();
    let error = format!(
        "PrepareMulticast: {}: refused\n{}: ",
        harness.participant(1),
        harness.participant(2)
    );
    harness.coordinator("--prepare", &[&error, "receive failed"], |coordinator| {
        harness.answer(RecordRequest::BeginCheckpoint, &[vec![], vec![]]);
        let [refused, lost] =
            [1, 2].map(|pid| harness.execute(pid, Operation::PrepareMulticast, vec![]));
        reply(refused, 1, Err("refused".to_owned()));
        std::thread::sleep(Duration::from_millis(100));
        assert!(
            coordinator.try_wait().unwrap().is_none(),
            "exited before every participant replied"
        );
        // Close without replying. A retry would still be queued after the coordinator exits.
        drop(lost);
    });
}

#[test]
fn silent_participant_fails_its_phase_at_the_carrier_timeout() {
    let mut harness = Harness::new();
    // Only the wait that must expire is short, so a slow host cannot fail another one.
    harness.carrier_timeout = Duration::from_secs(1);
    let error = format!("SaveAllocations: {}: ", harness.participant(1));
    let mut silent = None;
    // EAGAIN is the read timeout. A closed connection fails differently.
    harness.coordinator("--prepare", &[&error, "(os error 11)"], |_| {
        harness.answer(RecordRequest::BeginCheckpoint, &[vec![], vec![]]);
        harness.phase(Operation::PrepareMulticast);
        let [held, other] =
            [1, 2].map(|pid| harness.execute(pid, Operation::SaveAllocations, vec![]));
        reply(other, 2, completed(Operation::SaveAllocations, 0));
        // Keep the connection open until the coordinator exits.
        silent = Some(held);
    });
    drop(silent);
}

#[test]
fn completion_reply_with_wrong_pid_operation_kind_or_byte_count_fails() {
    let harness = Harness::new();
    // Participant 1 alone holds a shared allocation, so it must save 4096 bytes.
    let participants = [vec![shared()], vec![]];
    let owners = [vec![owner(1, A)], vec![]];
    let cases = [
        (
            Operation::PrepareMulticast,
            3,
            completed(Operation::PrepareMulticast, 0),
            "namespace PID changed: expected 1, actual 3",
        ),
        (
            Operation::PrepareMulticast,
            1,
            completed(Operation::LoadAllocations, 0),
            "expected operation PrepareMulticast, actual LoadAllocations",
        ),
        (
            Operation::PrepareMulticast,
            1,
            inspection(vec![]),
            "expected PrepareMulticast completion with 0 bytes, actual Inspection",
        ),
        (
            Operation::SaveAllocations,
            1,
            completed(Operation::SaveAllocations, 0),
            "expected_bytes 4096, bytes 0",
        ),
    ];
    for (operation, namespace_pid, result, detail) in cases {
        let phase = format!("{operation:?}: {}: ", harness.participant(1));
        harness.coordinator("--prepare", &[&phase, detail], |_| {
            harness.answer(RecordRequest::BeginCheckpoint, &participants);
            for &preceding in PREPARE.iter().take_while(|&&next| next != operation) {
                harness.phase(preceding);
            }
            let [first, second] = owners.clone();
            let expected_bytes = if operation == Operation::SaveAllocations {
                4096
            } else {
                0
            };
            let first = harness.execute_carrier(1, operation, expected_bytes, first);
            let second = harness.execute_carrier(2, operation, 0, second);
            reply(first, namespace_pid, result);
            reply(second, 2, completed(operation, 0));
        });
    }
}

#[test]
fn state_write_failure_after_prepare_sends_no_further_requests() {
    let mut harness = Harness::new();
    harness.state = harness.directory.path().join("missing/cuinterpose.state");
    let error = format!("publish checkpoint state {}", harness.state.display());
    harness.coordinator("--prepare", &[&error], |_| {
        harness.answer(RecordRequest::BeginCheckpoint, &[vec![], vec![]]);
        for operation in PREPARE {
            harness.phase(operation);
        }
    });
}

#[test]
fn carrier_size_overflow_fails_before_save_allocations() {
    let harness = Harness::new();
    let records = [(3, u64::MAX), (4, 1)].map(|(id, size)| {
        let allocation = AllocationReference {
            id: [id; 16],
            creator_pid: 2,
        };
        with!(
            shared(),
            Allocation.allocation = allocation,
            Allocation.size = size
        )
    });
    let error = format!(
        "SaveAllocations: {}: allocation size overflow",
        harness.participant(2)
    );
    harness.coordinator("--prepare", &[&error], |_| {
        harness.answer(RecordRequest::BeginCheckpoint, &[vec![], records.to_vec()]);
        harness.phase(Operation::PrepareMulticast);
    });
}

// Carrier ownership.

#[test]
fn live_creator_saves_shared_backing_even_if_importer_has_lower_pid() {
    let harness = Harness::new();
    let holder = with!(shared(), Allocation.allocation = A2);
    let owners = [vec![owner(2, A2)], vec![owner(2, A2)]];
    harness.prepare(&[vec![holder.clone()], vec![holder]], &owners, [0, 4096]);
}

#[test]
fn importer_saves_entire_backing_after_creator_released_it() {
    let harness = Harness::new();
    // The creator has released every local reference, and the importer maps only part of
    // the backing.
    let imported = with!(
        shared(),
        Allocation.size = 8192,
        Allocation.handle_types = 0,
        Allocation.virtual_allocation_handle_count = 0
    );
    let partial = with!(mapping(), Mapping.address = 0x30000, Mapping.offset = 4096);
    let participants = [vec![], vec![imported, partial]];
    harness.prepare(&participants, &[vec![], vec![owner(2, A)]], [0, 8192]);
    // LoadAllocations sizes come from the saved state, not the live inspection.
    harness.restore(&[vec![], vec![]], [0, 8192], &participants, &[]);
}

// Restore.

#[test]
fn state_file_sorts_records_and_restore_ignores_record_order() {
    let harness = Harness::new();
    let other = AllocationReference {
        id: [3; 16],
        creator_pid: 2,
    };
    let other = with!(allocation(), Allocation.allocation = other);
    let unsorted = [vec![mapping(), allocation()], vec![other.clone()]];
    let sorted = [vec![allocation(), mapping()], vec![other]];
    harness.prepare(&unsorted, &Owners::default(), [0, 0]);
    let saved: Manifest = protocol::decode(&std::fs::read(&harness.state).unwrap()).unwrap();
    assert_eq!(saved, (1..).zip(sorted.clone()).collect::<Manifest>());
    // Verification sorts both the restored records and the saved state.
    harness.restore(&unsorted, [0, 0], &unsorted, &[]);
    harness.write_state(&unsorted);
    harness.restore(&unsorted, [0, 0], &sorted, &[]);
}

#[test]
fn restore_with_missing_corrupt_or_mismatched_state_contacts_no_participant() {
    let harness = Harness::new();
    let unparsable = format!("cannot parse {}", harness.state.display());
    let mismatched = "restored processes do not match the checkpointed participants";
    // The coordinator restores processes 1 and 2.
    let checkpointed = |pids: &[NamespacePid]| {
        let manifest: Manifest = pids.iter().map(|&pid| (pid, Vec::new())).collect();
        protocol::encode(&manifest).unwrap()
    };
    let cases: [(Option<Vec<u8>>, &str); 4] = [
        (None, &unparsable),
        (Some(b"not-cuinterpose-state\n".to_vec()), &unparsable),
        (Some(checkpointed(&[1])), mismatched),
        (Some(checkpointed(&[1, 2, 3])), mismatched),
    ];
    for (state, error) in cases {
        match state {
            Some(state) => std::fs::write(&harness.state, state).unwrap(),
            None => std::fs::remove_file(&harness.state).unwrap_or(()),
        }
        harness.coordinator("--restore", &[error], |_| {});
    }
}

#[test]
fn restore_validates_saved_and_live_topologies_before_loading() {
    let harness = Harness::new();
    let error = "participant 1: unsupported allocation properties";
    let valid = [vec![allocation()], vec![]];
    let invalid = [
        vec![with!(allocation(), Allocation.allocation_type = 0)],
        vec![],
    ];
    for (saved, live) in [(&invalid, &valid), (&valid, &invalid)] {
        harness.write_state(saved);
        harness.coordinator("--restore", &[error], |_| {
            harness.answer(RecordRequest::Inspect, live);
        });
    }
}

#[test]
fn restore_fails_when_restored_records_differ_from_checkpoint() {
    let harness = Harness::new();
    let checkpoint = [vec![allocation(), mapping()], vec![]];
    harness.write_state(&checkpoint);
    let moved = with!(mapping(), Mapping.address = 0x30000);
    for (restored, detail) in [
        (vec![allocation(), moved], "record 1: expected Mapping"),
        (vec![allocation()], "expected 2 records, actual 1 records"),
    ] {
        let error =
            format!("restored topology does not match the checkpoint for participant 1: {detail}");
        harness.restore(&checkpoint, [0, 0], &[restored, vec![]], &[&error]);
    }
}

// Peer carriers (#550).

#[test]
fn unexported_allocation_with_peer_access_is_saved_to_host_carrier() {
    let harness = Harness::new();
    // An unexported allocation that another GPU can access has one holder.
    let accessed = with!(
        allocation(),
        Allocation.peer_access_granted = true,
        Allocation.handle_types = 0
    );
    let participants = [vec![accessed, mapping()], vec![]];
    harness.prepare(&participants, &[vec![owner(1, A)], vec![]], [4096, 0]);
    harness.restore(&participants, [4096, 0], &participants, &[]);
}

#[test]
fn sidecar_carriers_pass_scm_rights_fd_and_respect_keep_sidecar() {
    let harness = Harness::new();
    let accessed = with!(
        allocation(),
        Allocation.peer_access_granted = true,
        Allocation.handle_types = 0
    );
    let participants = [vec![accessed, mapping()], vec![]];
    let expected_owners = vec![owner(1, A)];
    let carrier_path = harness
        .directory
        .path()
        .join("carriers/cuinterpose-carrier-1.bin");

    // 1. Prepare unconditionally streams sidecar carriers: rank 1 (4096B) receives
    //    SaveSidecarAllocations + FD; rank 2 (0B) receives SaveAllocations without FD.
    let mut prep_cmd = Command::new(BINARY);
    prep_cmd
        .args(["--prepare", "--socket-dir"])
        .arg(harness.directory.path())
        .arg("--checkpoint-dir")
        .arg(harness.directory.path())
        .args(["--process", "1", "--process", "2"]);
    let mut coord = Coordinator::spawn(&mut prep_cmd, HANG_TIMEOUT);
    harness.answer(RecordRequest::BeginCheckpoint, &participants);
    harness.phase(Operation::PrepareMulticast);
    let wm_path = harness
        .directory
        .path()
        .join("carriers/cuinterpose-carrier-1.bin.wm");
    {
        use std::os::unix::fs::FileExt;
        let (conn1, _) = harness.listeners[&1].accept().unwrap();
        let (req1, [fd1, wm_fd1]): (Request, _) = protocol::receive_fds(&conn1, 2).unwrap();
        assert_eq!(
            format!("{req1:?}"),
            format!(
                "{:?}",
                Request::SaveSidecarAllocations {
                    namespace_pid: 1,
                    owners: expected_owners.clone(),
                    uploader_reserve_mib: None,
                    active_peers: Some(1),
                }
            )
        );
        let mut file1 = File::from(fd1.expect("expected sidecar FD for rank 1"));
        let wm_file1 = File::from(wm_fd1.expect("expected sidecar watermark FD for rank 1"));
        let mut initial_wm = [0xffu8; 8];
        wm_file1.read_exact_at(&mut initial_wm, 0).unwrap();
        assert_eq!(u64::from_le_bytes(initial_wm), 0);
        file1.write_all(&vec![0x5au8; 4096]).unwrap();
        wm_file1.write_all_at(&4096u64.to_le_bytes(), 0).unwrap();
        drop(file1);
        drop(wm_file1);

        let (conn2, _) = harness.listeners[&2].accept().unwrap();
        let (req2, fd2): (Request, _) = protocol::receive(&conn2).unwrap();
        assert!(fd2.is_none(), "rank 2 has 0 bytes so no FD expected");
        assert_eq!(
            format!("{req2:?}"),
            format!(
                "{:?}",
                Request::SaveAllocations {
                    namespace_pid: 2,
                    owners: Vec::new(),
                }
            )
        );
        reply(conn2, 2, completed(Operation::SaveAllocations, 0));
        reply(conn1, 1, completed(Operation::SaveAllocations, 4096));
    }
    harness.phase(Operation::PrepareUnicast);
    let (status, stderr) = coord.finish();
    assert!(status.success(), "{stderr}");
    assert_eq!(std::fs::read(&carrier_path).unwrap(), vec![0x5au8; 4096]);
    assert_eq!(
        std::fs::read(&wm_path).unwrap(),
        4096u64.to_le_bytes().to_vec()
    );

    // 2. Restore with --keep-sidecar: punch_holes=false and carrier file remains on disk.
    for keep in [true, false] {
        let mut rst_cmd = Command::new(BINARY);
        rst_cmd.arg("--restore");
        if keep {
            rst_cmd.arg("--keep-sidecar");
        }
        rst_cmd
            .arg("--socket-dir")
            .arg(harness.directory.path())
            .arg("--checkpoint-dir")
            .arg(harness.directory.path())
            .args(["--process", "1", "--process", "2"]);
        let mut rst = Coordinator::spawn(&mut rst_cmd, HANG_TIMEOUT);
        harness.answer(RecordRequest::Inspect, &participants);
        {
            let (conn1, _) = harness.listeners[&1].accept().unwrap();
            let (req1, fd1): (Request, _) = protocol::receive(&conn1).unwrap();
            assert_eq!(
                format!("{req1:?}"),
                format!(
                    "{:?}",
                    Request::LoadSidecarAllocations {
                        namespace_pid: 1,
                        punch_holes: !keep,
                        expected_bytes: Some(4096),
                        active_peers: Some(1),
                    }
                )
            );
            let mut buf = Vec::new();
            File::from(fd1.expect("expected sidecar FD on restore"))
                .read_to_end(&mut buf)
                .unwrap();
            assert_eq!(buf.len(), 4096);

            let conn2 = harness.execute(2, Operation::LoadAllocations, Vec::new());
            reply(conn2, 2, completed(Operation::LoadAllocations, 0));
            reply(conn1, 1, completed(Operation::LoadAllocations, 4096));
        }
        for &op in &RESTORE[1..] {
            harness.phase(op);
        }
        harness.answer(RecordRequest::Inspect, &participants);
        let (rst_status, rst_stderr) = rst.finish();
        assert!(rst_status.success(), "{rst_stderr}");
        assert_eq!(carrier_path.exists(), keep);
        assert_eq!(wm_path.exists(), keep);
    }
}

#[test]
fn failed_sidecar_save_removes_both_carrier_and_watermark_files() {
    let harness = Harness::new();
    let participants = [vec![shared()], vec![]];
    let owners = [vec![owner(1, A)], vec![]];
    let carrier_path = harness
        .directory
        .path()
        .join("carriers/cuinterpose-carrier-1.bin");
    let wm_path = harness
        .directory
        .path()
        .join("carriers/cuinterpose-carrier-1.bin.wm");
    let phase_err = format!("SaveAllocations: {}: refused", harness.participant(1));
    harness.coordinator("--prepare", &[&phase_err], |_| {
        harness.answer(RecordRequest::BeginCheckpoint, &participants);
        harness.phase(Operation::PrepareMulticast);
        let [first, second] = owners.clone();
        let conn1 = harness.execute_carrier(1, Operation::SaveAllocations, 4096, first);
        let conn2 = harness.execute_carrier(2, Operation::SaveAllocations, 0, second);
        assert!(carrier_path.exists());
        assert!(wm_path.exists());
        reply(conn1, 1, Err("refused".to_owned()));
        reply(conn2, 2, completed(Operation::SaveAllocations, 0));
    });
    assert!(!carrier_path.exists());
    assert!(!wm_path.exists());
}

#[test]
fn prepare_propagates_uploader_reserve_mib_flag_to_participants() {
    use std::os::unix::fs::FileExt;

    let harness = Harness::new();
    let participants = [vec![shared()], vec![]];
    let expected_owners = vec![owner(1, A)];

    // --uploader-reserve-mib is valid only with --prepare.
    let mut bad_cmd = Command::new(BINARY);
    bad_cmd
        .args([
            "--inspect",
            "--uploader-reserve-mib",
            "3686",
            "--socket-dir",
        ])
        .arg(harness.directory.path())
        .args(["--process", "1", "--process", "2"]);
    let (bad_status, _) = Coordinator::spawn(&mut bad_cmd, HANG_TIMEOUT).finish();
    assert!(!bad_status.success());

    let mut prep_cmd = Command::new(BINARY);
    prep_cmd
        .args([
            "--prepare",
            "--uploader-reserve-mib",
            "3686",
            "--socket-dir",
        ])
        .arg(harness.directory.path())
        .arg("--checkpoint-dir")
        .arg(harness.directory.path())
        .args(["--process", "1", "--process", "2"]);
    let mut coord = Coordinator::spawn(&mut prep_cmd, HANG_TIMEOUT);

    for (pid, records) in (1..).zip(&participants) {
        let conn = harness.request(
            pid,
            Request::BeginCheckpoint {
                namespace_pid: pid,
                uploader_reserve_mib: Some(3686),
            },
        );
        reply(conn, pid, inspection(records.clone()));
    }
    harness.phase(Operation::PrepareMulticast);
    {
        let (conn1, [fd1, wm_fd1]) = harness.request_fds(
            1,
            Request::SaveSidecarAllocations {
                namespace_pid: 1,
                owners: expected_owners,
                uploader_reserve_mib: Some(3686),
                active_peers: Some(1),
            },
            2,
        );
        let mut file1 = File::from(fd1.expect("expected sidecar FD"));
        let wm_file1 = File::from(wm_fd1.expect("expected watermark FD"));
        file1.write_all(&vec![0x5au8; 4096]).unwrap();
        wm_file1.write_all_at(&4096u64.to_le_bytes(), 0).unwrap();
        drop(file1);
        drop(wm_file1);

        let conn2 = harness.request(
            2,
            Request::SaveAllocations {
                namespace_pid: 2,
                owners: Vec::new(),
            },
        );
        reply(conn2, 2, completed(Operation::SaveAllocations, 0));
        reply(conn1, 1, completed(Operation::SaveAllocations, 4096));
    }
    harness.phase(Operation::PrepareUnicast);
    let (status, stderr) = coord.finish();
    assert!(status.success(), "{stderr}");
}

#[test]
fn prepare_and_restore_count_only_carrier_bearing_peers_across_cpu_helpers() {
    use std::os::unix::fs::FileExt;

    let dir = tempfile::tempdir().unwrap();
    let pids = [1u32, 2, 3, 4, 5];
    let mut listeners = BTreeMap::new();
    for &pid in &pids {
        let sock = protocol::socket_path(dir.path(), pid);
        listeners.insert(pid, UnixListener::bind(sock).unwrap());
    }

    let make_carrier_rec = |pid: u32, tag: u8| {
        let alloc_ref = AllocationReference {
            id: [tag; 16],
            creator_pid: pid,
        };
        with!(shared(), Allocation.allocation = alloc_ref)
    };

    let records_by_pid: BTreeMap<u32, Vec<Record>> = BTreeMap::from([
        (1, vec![make_carrier_rec(1, 0x11)]),
        (2, Vec::new()),
        (3, vec![make_carrier_rec(3, 0x33)]),
        (4, Vec::new()),
        (5, vec![make_carrier_rec(5, 0x55)]),
    ]);

    let mut prep_cmd = Command::new(BINARY);
    prep_cmd
        .args(["--prepare", "--socket-dir"])
        .arg(dir.path())
        .arg("--checkpoint-dir")
        .arg(dir.path());
    for &pid in &pids {
        prep_cmd.arg("--process").arg(pid.to_string());
    }
    let mut prep = Coordinator::spawn(&mut prep_cmd, HANG_TIMEOUT);

    for &pid in &pids {
        let (conn, _) = listeners[&pid].accept().unwrap();
        let (req, fd): (Request, _) = protocol::receive(&conn).unwrap();
        assert!(fd.is_none());
        match req {
            Request::BeginCheckpoint { namespace_pid, .. } => assert_eq!(namespace_pid, pid),
            other => panic!("expected BeginCheckpoint for {pid}, got {other:?}"),
        }
        reply(conn, pid, inspection(records_by_pid[&pid].clone()));
    }
    for &pid in &pids {
        let (conn, _) = listeners[&pid].accept().unwrap();
        let (req, _): (Request, _) = protocol::receive(&conn).unwrap();
        match req {
            Request::Execute {
                namespace_pid,
                operation,
            } => {
                assert_eq!(namespace_pid, pid);
                assert_eq!(operation, Operation::PrepareMulticast);
            }
            other => panic!("expected PrepareMulticast for {pid}, got {other:?}"),
        }
        reply(conn, pid, completed(Operation::PrepareMulticast, 0));
    }
    for &pid in &pids {
        let (conn, _) = listeners[&pid].accept().unwrap();
        let (req, [fd, wm_fd]): (Request, _) = protocol::receive_fds(&conn, 2).unwrap();
        if matches!(pid, 1 | 3 | 5) {
            match req {
                Request::SaveSidecarAllocations {
                    namespace_pid,
                    active_peers,
                    ..
                } => {
                    assert_eq!(namespace_pid, pid);
                    assert_eq!(active_peers, Some(3));
                }
                other => panic!("expected SaveSidecarAllocations for {pid}, got {other:?}"),
            }
            let mut f = File::from(fd.unwrap());
            let wf = File::from(wm_fd.unwrap());
            f.write_all(&vec![0xa5u8; 4096]).unwrap();
            wf.write_all_at(&4096u64.to_le_bytes(), 0).unwrap();
            reply(conn, pid, completed(Operation::SaveAllocations, 4096));
        } else {
            assert!(fd.is_none() && wm_fd.is_none());
            match req {
                Request::SaveAllocations { namespace_pid, .. } => assert_eq!(namespace_pid, pid),
                other => panic!("expected SaveAllocations for {pid}, got {other:?}"),
            }
            reply(conn, pid, completed(Operation::SaveAllocations, 0));
        }
    }
    for &pid in &pids {
        let (conn, _) = listeners[&pid].accept().unwrap();
        let (req, _): (Request, _) = protocol::receive(&conn).unwrap();
        match req {
            Request::Execute {
                namespace_pid,
                operation,
            } => {
                assert_eq!(namespace_pid, pid);
                assert_eq!(operation, Operation::PrepareUnicast);
            }
            other => panic!("expected PrepareUnicast for {pid}, got {other:?}"),
        }
        reply(conn, pid, completed(Operation::PrepareUnicast, 0));
    }
    let (prep_status, prep_stderr) = prep.finish();
    assert!(prep_status.success(), "{prep_stderr}");
    assert!(
        prep_stderr.contains("peers=5 active_carrier_peers=3"),
        "{prep_stderr}"
    );

    let mut rst_cmd = Command::new(BINARY);
    rst_cmd
        .args(["--restore", "--socket-dir"])
        .arg(dir.path())
        .arg("--checkpoint-dir")
        .arg(dir.path());
    for &pid in &pids {
        rst_cmd.arg("--process").arg(pid.to_string());
    }
    let mut rst = Coordinator::spawn(&mut rst_cmd, HANG_TIMEOUT);
    for &pid in &pids {
        let (conn, _) = listeners[&pid].accept().unwrap();
        let (_req, _): (Request, _) = protocol::receive(&conn).unwrap();
        reply(conn, pid, inspection(records_by_pid[&pid].clone()));
    }
    for &pid in &pids {
        let (conn, _) = listeners[&pid].accept().unwrap();
        let (req, fd): (Request, _) = protocol::receive(&conn).unwrap();
        if matches!(pid, 1 | 3 | 5) {
            match req {
                Request::LoadSidecarAllocations {
                    namespace_pid,
                    active_peers,
                    expected_bytes,
                    ..
                } => {
                    assert_eq!(namespace_pid, pid);
                    assert_eq!(active_peers, Some(3));
                    assert_eq!(expected_bytes, Some(4096));
                }
                other => panic!("expected LoadSidecarAllocations for {pid}, got {other:?}"),
            }
            drop(fd.unwrap());
            reply(conn, pid, completed(Operation::LoadAllocations, 4096));
        } else {
            assert!(fd.is_none());
            reply(conn, pid, completed(Operation::LoadAllocations, 0));
        }
    }
    for &op in &RESTORE[1..] {
        for &pid in &pids {
            let (conn, _) = listeners[&pid].accept().unwrap();
            let (_req, _): (Request, _) = protocol::receive(&conn).unwrap();
            reply(conn, pid, completed(op, 0));
        }
    }
    for &pid in &pids {
        let (conn, _) = listeners[&pid].accept().unwrap();
        let (_req, _): (Request, _) = protocol::receive(&conn).unwrap();
        reply(conn, pid, inspection(records_by_pid[&pid].clone()));
    }
    let (rst_status, rst_stderr) = rst.finish();
    assert!(rst_status.success(), "{rst_stderr}");
    assert!(
        rst_stderr.contains("peers=5 active_carrier_peers=3"),
        "{rst_stderr}"
    );
}
