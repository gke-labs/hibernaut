// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES.
// Modifications Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

//! Process runtime initialization, publication, and failure state.

mod control;

use crate::error::{Error, Result};
use crate::memory::{ProcessState, checkpoint::Phase, host_carrier::SidecarIoWorker, sharing};
use cudarc::driver::sys::CUresult::*;
use cuinterpose_protocol::NamespacePid;
use std::cell::Cell;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, TryLockError};
use std::time::{Duration, Instant};

pub(crate) fn current_tid() -> u32 {
    let raw = unsafe { libc::syscall(libc::SYS_gettid) };
    u32::try_from(raw).unwrap_or(0)
}

pub(crate) fn wait_for_tid_slot(slot: &AtomicU32, deadline: Instant) -> u32 {
    loop {
        let tid = slot.load(Ordering::Acquire);
        if tid != 0 || Instant::now() >= deadline {
            return tid;
        }
        std::thread::sleep(Duration::from_micros(250));
    }
}

pub(crate) static RUNTIME_FAILED: AtomicBool = AtomicBool::new(false);

const GATE_OPEN: u32 = 0;
const GATE_PAUSED: u32 = 1;
const GATE_FAILED: u32 = 2;
const DEFAULT_HOOK_PAUSE_TIMEOUT_MS: u64 = 500;
const HOOK_GATE_WAIT_SLICE: Duration = Duration::from_secs(1);
const DEFAULT_DEAD_AGENT_PAUSE_LEASE_NS: u64 = 15_000_000_000; // 15s
const FUTEX_WAIT_PRIVATE: libc::c_int = libc::FUTEX_WAIT | libc::FUTEX_PRIVATE_FLAG;
const FUTEX_WAKE_PRIVATE: libc::c_int = libc::FUTEX_WAKE | libc::FUTEX_PRIVATE_FLAG;

fn monotonic_now_ns() -> u64 {
    let mut ts = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: `ts` is a valid writable `timespec` on the stack.
    let rc = unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &raw mut ts) };
    if rc != 0 || ts.tv_sec < 0 {
        return 1;
    }
    (ts.tv_sec as u64)
        .saturating_mul(1_000_000_000)
        .saturating_add(ts.tv_nsec as u64)
        .max(1)
}

fn is_checkpoint_in_flight() -> bool {
    let Ok(runtime) = process_runtime() else {
        return false;
    };
    match runtime.state.try_lock() {
        Ok(state) => state.phase != Phase::Active,
        // If the control thread is actively holding `runtime.state` (e.g. during
        // `BeginCheckpoint`), treat the checkpoint as in flight so the gate stays closed.
        Err(TryLockError::WouldBlock) => true,
        Err(TryLockError::Poisoned(_)) => false,
    }
}

fn futex_wait(word: &AtomicU32, expected: u32, timeout: Option<Duration>) {
    let ts_storage;
    let ts_ptr = match timeout {
        Some(dur) => {
            ts_storage = libc::timespec {
                tv_sec: dur.as_secs().min(i64::MAX as u64) as libc::time_t,
                tv_nsec: i64::from(dur.subsec_nanos()),
            };
            &raw const ts_storage
        }
        None => std::ptr::null(),
    };
    let _ = unsafe {
        libc::syscall(
            libc::SYS_futex,
            word.as_ptr(),
            FUTEX_WAIT_PRIVATE,
            expected,
            ts_ptr,
            std::ptr::null::<u32>(),
            0u32,
        )
    };
}

fn futex_wake_all(word: &AtomicU32) {
    let _ = unsafe {
        libc::syscall(
            libc::SYS_futex,
            word.as_ptr(),
            FUTEX_WAKE_PRIVATE,
            i32::MAX,
            std::ptr::null::<libc::timespec>(),
            std::ptr::null::<u32>(),
            0u32,
        )
    };
}

struct HookGateState {
    gate: AtomicU32,
    active_hooks: AtomicUsize,
    zero_seq: AtomicU32,
    paused_at_ns: AtomicU64,
}

impl HookGateState {
    const fn new() -> Self {
        Self {
            gate: AtomicU32::new(GATE_OPEN),
            active_hooks: AtomicUsize::new(0),
            zero_seq: AtomicU32::new(0),
            paused_at_ns: AtomicU64::new(0),
        }
    }

    fn enter_outermost(&self, failed: &AtomicBool) -> Result<()> {
        self.enter_outermost_with_lease(
            failed,
            DEFAULT_DEAD_AGENT_PAUSE_LEASE_NS,
            is_checkpoint_in_flight,
        )
    }

    fn enter_outermost_with_lease(
        &self,
        failed: &AtomicBool,
        lease_ns: u64,
        is_checkpoint_active: impl Fn() -> bool,
    ) -> Result<()> {
        let wait_slice = Duration::from_nanos(lease_ns.max(5_000_000)).min(HOOK_GATE_WAIT_SLICE);
        loop {
            if failed.load(Ordering::Acquire) || self.gate.load(Ordering::Acquire) == GATE_FAILED {
                return Err(Error::RuntimeFailed);
            }
            if self.gate.load(Ordering::Acquire) == GATE_OPEN {
                self.active_hooks.fetch_add(1, Ordering::SeqCst);
                if self.gate.load(Ordering::SeqCst) == GATE_OPEN {
                    if failed.load(Ordering::Acquire) {
                        self.leave_outermost();
                        return Err(Error::RuntimeFailed);
                    }
                    return Ok(());
                }
                self.leave_outermost();
            }
            if failed.load(Ordering::Acquire) || self.gate.load(Ordering::Acquire) == GATE_FAILED {
                return Err(Error::RuntimeFailed);
            }
            futex_wait(&self.gate, GATE_PAUSED, Some(wait_slice));
            if self.gate.load(Ordering::Acquire) == GATE_PAUSED && lease_ns > 0 {
                let paused_at = self.paused_at_ns.load(Ordering::Acquire);
                if paused_at != 0 {
                    let now_ns = monotonic_now_ns();
                    if now_ns.saturating_sub(paused_at) >= lease_ns {
                        if is_checkpoint_active() {
                            self.paused_at_ns.store(now_ns, Ordering::Release);
                        } else {
                            self.resume();
                        }
                    }
                }
            }
        }
    }

    fn leave_outermost(&self) {
        if self.active_hooks.fetch_sub(1, Ordering::SeqCst) == 1
            && self.gate.load(Ordering::SeqCst) != GATE_OPEN
        {
            self.zero_seq.fetch_add(1, Ordering::SeqCst);
            futex_wake_all(&self.zero_seq);
        }
    }

    fn pause(&self, failed: &AtomicBool, timeout: Duration) -> Result<()> {
        if failed.load(Ordering::Acquire) {
            return Err(Error::RuntimeFailed);
        }
        if self
            .gate
            .compare_exchange(GATE_OPEN, GATE_PAUSED, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok()
            || (self.gate.load(Ordering::SeqCst) == GATE_PAUSED
                && self.paused_at_ns.load(Ordering::Acquire) == 0)
        {
            self.paused_at_ns
                .store(monotonic_now_ns(), Ordering::Release);
        }
        if self.gate.load(Ordering::SeqCst) == GATE_FAILED {
            return Err(Error::RuntimeFailed);
        }
        let deadline = Instant::now() + timeout;
        loop {
            let seq = self.zero_seq.load(Ordering::SeqCst);
            if self.active_hooks.load(Ordering::SeqCst) == 0 {
                return Ok(());
            }
            if failed.load(Ordering::Acquire) || self.gate.load(Ordering::Acquire) == GATE_FAILED {
                self.resume();
                return Err(Error::RuntimeFailed);
            }
            let now = Instant::now();
            if now >= deadline {
                self.resume();
                return Err(Error::from(CUDA_ERROR_NOT_READY));
            }
            futex_wait(&self.zero_seq, seq, Some(deadline - now));
        }
    }

    fn close_for_checkpoint(&self) {
        if self
            .gate
            .compare_exchange(GATE_OPEN, GATE_PAUSED, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok()
        {
            self.paused_at_ns
                .store(monotonic_now_ns(), Ordering::Release);
        }
    }

    fn resume(&self) {
        if self
            .gate
            .compare_exchange(GATE_PAUSED, GATE_OPEN, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok()
        {
            self.paused_at_ns.store(0, Ordering::Release);
            futex_wake_all(&self.gate);
        }
    }

    fn mark_failed(&self, failed: &AtomicBool) {
        failed.store(true, Ordering::Release);
        self.paused_at_ns.store(0, Ordering::Release);
        self.gate.store(GATE_FAILED, Ordering::SeqCst);
        self.zero_seq.fetch_add(1, Ordering::SeqCst);
        futex_wake_all(&self.zero_seq);
        futex_wake_all(&self.gate);
    }
}

static GLOBAL_HOOK_GATE: HookGateState = HookGateState::new();

thread_local! {
    // Cell<usize> has no Drop glue, so glibc never registers __cxa_thread_atexit_impl
    // or allocates TLS destructor nodes.
    static HOOK_DEPTH: Cell<usize> = const { Cell::new(0) };
}

pub(crate) struct HookGuard {
    gate: &'static HookGateState,
    outermost: bool,
}

impl Drop for HookGuard {
    fn drop(&mut self) {
        let depth = HOOK_DEPTH.get();
        debug_assert!(depth > 0);
        HOOK_DEPTH.set(depth - 1);
        if self.outermost {
            self.gate.leave_outermost();
        }
    }
}

pub(crate) fn enter_hook() -> Result<HookGuard> {
    ready()?;
    let depth = HOOK_DEPTH.get();
    if depth > 0 {
        HOOK_DEPTH.set(depth + 1);
        return Ok(HookGuard {
            gate: &GLOBAL_HOOK_GATE,
            outermost: false,
        });
    }
    GLOBAL_HOOK_GATE.enter_outermost(&RUNTIME_FAILED)?;
    HOOK_DEPTH.set(1);
    if let Ok(cache) = export_cache() {
        cache.reap_retired_if_needed();
    }
    Ok(HookGuard {
        gate: &GLOBAL_HOOK_GATE,
        outermost: true,
    })
}

pub(crate) fn hook_pause_timeout() -> Duration {
    static TIMEOUT: OnceLock<Duration> = OnceLock::new();
    *TIMEOUT.get_or_init(|| {
        let ms = std::env::var("CUINTERPOSE_HOOK_PAUSE_TIMEOUT_MS")
            .ok()
            .and_then(|raw| raw.trim().parse::<u64>().ok())
            .filter(|&ms| ms > 0 && ms <= 60_000)
            .unwrap_or(DEFAULT_HOOK_PAUSE_TIMEOUT_MS);
        Duration::from_millis(ms)
    })
}

pub(crate) fn pause_hooks(timeout: Duration) -> Result<()> {
    ready()?;
    GLOBAL_HOOK_GATE.pause(&RUNTIME_FAILED, timeout)
}

pub(crate) fn close_hook_gate() {
    GLOBAL_HOOK_GATE.close_for_checkpoint();
}

pub(crate) fn resume_hooks() {
    GLOBAL_HOOK_GATE.resume();
}

pub(crate) fn mark_runtime_failed() {
    GLOBAL_HOOK_GATE.mark_failed(&RUNTIME_FAILED);
}

struct ProcessRuntime {
    pid: libc::pid_t,
    state: Mutex<ProcessState>,
    export_cache: sharing::ExportCache,
    sidecar_io: Option<SidecarIoWorker>,
    control_tid: Option<Arc<AtomicU32>>,
    peer_tid: Option<Arc<AtomicU32>>,
    socket_dir: PathBuf,
    socket_path: PathBuf,
}
// Once published after CUDA initialization, this runtime belongs to its creating
// process and must never be reset or reused in a fork child.
static RUNTIME: OnceLock<ProcessRuntime> = OnceLock::new();
static INSTALL_LOCK: Mutex<()> = Mutex::new(());

fn process_runtime() -> Result<&'static ProcessRuntime> {
    let runtime = RUNTIME
        .get()
        .ok_or(Error::Startup("runtime is not initialized"))?;
    // Check ownership before touching any mutex inherited from another process.
    if runtime.pid != unsafe { libc::getpid() } {
        return Err(Error::Startup("runtime belongs to another process"));
    }
    Ok(runtime)
}

pub fn ready() -> Result<()> {
    process_runtime()?;
    if RUNTIME_FAILED.load(Ordering::Acquire) {
        return Err(Error::RuntimeFailed);
    }
    Ok(())
}

pub fn export_cache() -> Result<&'static sharing::ExportCache> {
    Ok(&process_runtime()?.export_cache)
}

pub fn socket_dir() -> Result<&'static Path> {
    Ok(&process_runtime()?.socket_dir)
}

pub(crate) fn worker_tids() -> Vec<u32> {
    let Ok(runtime) = process_runtime() else {
        return Vec::new();
    };
    let deadline = Instant::now() + Duration::from_millis(50);
    let mut out = Vec::with_capacity(12);
    if let Some(slot) = &runtime.control_tid {
        let tid = wait_for_tid_slot(slot, deadline);
        if tid != 0 {
            out.push(tid);
        }
    }
    if let Some(slot) = &runtime.peer_tid {
        let tid = wait_for_tid_slot(slot, deadline);
        if tid != 0 {
            out.push(tid);
        }
    }
    if let Some(worker) = &runtime.sidecar_io {
        worker.collect_worker_tids(&mut out, deadline);
    }
    out.sort_unstable();
    out.dedup();
    out
}

pub(crate) fn sidecar_io() -> Result<&'static SidecarIoWorker> {
    if let Ok(runtime) = process_runtime()
        && let Some(worker) = &runtime.sidecar_io
    {
        return Ok(worker);
    }
    #[cfg(test)]
    {
        static TEST_WORKER: OnceLock<SidecarIoWorker> = OnceLock::new();
        Ok(TEST_WORKER.get_or_init(|| SidecarIoWorker::spawn().expect("test sidecar io worker")))
    }
    #[cfg(not(test))]
    {
        Err(Error::Startup("sidecar I/O worker is not initialized"))
    }
}

fn published() -> bool {
    RUNTIME.get().is_some()
}

pub fn initialize() -> Result<()> {
    if published() {
        return ready();
    }
    if RUNTIME_FAILED.load(Ordering::Acquire) {
        return Err(Error::RuntimeFailed);
    }
    thread_local! {
        // A thread-local guard rejects reentry without making other threads wait to
        // prepare runtime candidates. A global guard could deadlock with the loader,
        // while Cell<bool> also avoids TLS destructors and loader registration.
        static PREPARING: Cell<bool> = const { Cell::new(false) };
    }
    if PREPARING.replace(true) {
        return Err(Error::Startup("recursive runtime initialization"));
    }
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            PREPARING.set(false);
        }
    }
    let _reset = Reset;
    // Do not hold the installation lock while creating threads or registering TLS. A
    // constructor that holds the loader lock can prepare its own runtime candidate
    // while another caller waits in Rust's thread startup.
    let mut candidate = RuntimeCandidate::prepare();
    {
        let _installation = INSTALL_LOCK
            .lock()
            .map_err(|_| Error::Startup("installation mutex poisoned"))?;
        // Use an already published healthy runtime even if this candidate failed.
        let result = if RUNTIME_FAILED.load(Ordering::Acquire) {
            Err(Error::RuntimeFailed)
        } else if published() {
            Ok(())
        } else {
            match candidate {
                Ok(Some(ref mut candidate)) => install_runtime(candidate),
                Ok(None) => Ok(()),
                Err(error) => Err(error),
            }
        };
        if result.is_err() {
            mark_runtime_failed();
        }
        result
    }
    // Release the installation lock before dropping unused workers and failed
    // listeners.
}

// Borrowing the candidate under INSTALL_LOCK keeps its cleanup outside the installation
// mutex.
fn install_runtime(candidate: &mut RuntimeCandidate) -> Result<()> {
    let runtime = candidate.runtime.as_mut().unwrap();
    candidate.workers.activate(
        runtime
            .socket_path
            .to_str()
            .ok_or(Error::Startup("control socket path is not UTF-8"))?,
    )?;
    runtime.sidecar_io = candidate.workers.take_sidecar_io();
    let (control_tid, peer_tid) = candidate.workers.take_worker_tids();
    runtime.control_tid = control_tid;
    runtime.peer_tid = peer_tid;
    // The installation lock serializes installation. OnceLock only publishes the
    // runtime.
    if RUNTIME.set(*candidate.runtime.take().unwrap()).is_err() {
        unreachable!("runtime installed under installation lock");
    }
    Ok(())
}

#[cfg(test)]
pub(crate) fn install_test_runtime_without_driver() -> Result<PathBuf> {
    let mut runtime = prepare_runtime()?;
    let namespace_pid = runtime
        .state
        .get_mut()
        .map_err(|_| Error::Startup("CUDA state mutex poisoned"))?
        .namespace_pid;
    let socket_path = runtime.socket_path.clone();
    let Some(workers) = control::PreparedWorkers::prepare(namespace_pid)? else {
        return Err(Error::Startup("runtime already published"));
    };
    let mut candidate = RuntimeCandidate {
        runtime: Some(runtime),
        workers,
    };
    let _installation = INSTALL_LOCK
        .lock()
        .map_err(|_| Error::Startup("installation mutex poisoned"))?;
    install_runtime(&mut candidate)?;
    Ok(socket_path)
}

struct RuntimeCandidate {
    // Ownership moves out of the candidate only when the runtime is published in
    // RUNTIME, leaving unused candidates responsible for cleanup.
    runtime: Option<Box<ProcessRuntime>>,
    workers: control::PreparedWorkers,
}

impl RuntimeCandidate {
    fn prepare() -> Result<Option<Self>> {
        crate::driver::initialize()?;
        // Prime libcuda TLS on the calling thread while zero threads are stopped.
        let _ = crate::driver::context();
        let mut runtime = prepare_runtime()?;
        // None means another caller published the runtime before more workers were
        // needed.
        if published() {
            return Ok(None);
        }
        let namespace_pid = runtime
            .state
            .get_mut()
            .map_err(|_| Error::Startup("CUDA state mutex poisoned"))?
            .namespace_pid;
        let Some(workers) = control::PreparedWorkers::prepare(namespace_pid)? else {
            return Ok(None);
        };
        Ok(Some(Self {
            runtime: Some(runtime),
            workers,
        }))
    }
}

impl Drop for RuntimeCandidate {
    fn drop(&mut self) {
        if let Some(runtime) = &mut self.runtime
            && let Some(path) = runtime.socket_path.to_str()
        {
            self.workers.cleanup(path);
        }
    }
}

fn prepare_runtime() -> Result<Box<ProcessRuntime>> {
    let pid = unsafe { libc::getpid() };
    let namespace_pid =
        NamespacePid::try_from(pid).map_err(|_| Error::Startup("invalid namespace PID"))?;
    // Endpoints live in the container's /tmp, so they need no Snapshot volume. Tests
    // override the directory to isolate concurrent runs.
    let directory = std::env::var("CUINTERPOSE_SOCKET_DIR").unwrap_or_else(|_| "/tmp".into());
    if !directory.starts_with('/') {
        return Err(Error::Startup("socket directory must be absolute"));
    }
    let socket_dir = PathBuf::from(directory);
    let socket_path = cuinterpose_protocol::socket_path(&socket_dir, namespace_pid);
    std::os::unix::net::SocketAddr::from_pathname(&socket_path)
        .map_err(|error| Error::io("create control socket address", error))?;
    let state = ProcessState::new(namespace_pid);
    Ok(Box::new(ProcessRuntime {
        pid,
        state: Mutex::new(state),
        export_cache: sharing::ExportCache::default(),
        sidecar_io: None,
        control_tid: None,
        peer_tid: None,
        socket_dir,
        socket_path,
    }))
}

pub fn get() -> Result<MutexGuard<'static, ProcessState>> {
    let runtime = process_runtime()?;
    if RUNTIME_FAILED.load(Ordering::Acquire) {
        return Err(Error::RuntimeFailed);
    }
    let state = runtime
        .state
        .lock()
        .map_err(|_| Error::Startup("CUDA state mutex poisoned"))?;
    // The peer service may have failed while this caller waited for the lock. Check
    // again before allowing runtime operations.
    if RUNTIME_FAILED.load(Ordering::Acquire) {
        return Err(Error::RuntimeFailed);
    }
    Ok(state)
}

pub fn try_get(timeout: Duration) -> Result<MutexGuard<'static, ProcessState>> {
    let runtime = process_runtime()?;
    if RUNTIME_FAILED.load(Ordering::Acquire) {
        return Err(Error::RuntimeFailed);
    }
    let deadline = Instant::now() + timeout;
    loop {
        match runtime.state.try_lock() {
            Ok(state) => {
                if RUNTIME_FAILED.load(Ordering::Acquire) {
                    return Err(Error::RuntimeFailed);
                }
                return Ok(state);
            }
            Err(TryLockError::Poisoned(_)) => {
                return Err(Error::Startup("CUDA state mutex poisoned"));
            }
            Err(TryLockError::WouldBlock) => {
                if RUNTIME_FAILED.load(Ordering::Acquire) {
                    return Err(Error::RuntimeFailed);
                }
                if Instant::now() >= deadline {
                    return Err(Error::from(CUDA_ERROR_NOT_READY));
                }
                std::thread::sleep(Duration::from_millis(1));
            }
        }
    }
}

/// LOAD already finished using the carrier layout. Clear it even if the peer worker
/// subsequently failed, while retaining the ownership check before taking the mutex.
pub(crate) fn release_host_arena() {
    if let Ok(runtime) = process_runtime()
        && let Ok(mut state) = runtime.state.lock()
    {
        state.arena = None;
    }
}

#[cfg(test)]
pub(crate) fn install_for_test(state: ProcessState) {
    let mut runtime = prepare_runtime().unwrap();
    runtime.state = Mutex::new(state);
    assert!(RUNTIME.set(*runtime).is_ok());
}

#[cfg(test)]
pub(crate) fn has_arena_for_test() -> bool {
    process_runtime()
        .ok()
        .and_then(|runtime| runtime.state.lock().ok().map(|state| state.arena.is_some()))
        .unwrap_or(false)
}

pub(super) fn active() -> Result<MutexGuard<'static, ProcessState>> {
    let state = get()?;
    if state.phase != Phase::Active {
        return Err(Error::from(CUDA_ERROR_NOT_READY));
    }
    Ok(state)
}

/// After CUDA or tracking state changes, a failure is not recoverable. Do not return to
/// an application if its recorded state no longer matches the driver.
pub(crate) fn must_complete<T>(result: Result<T>) -> T {
    result.unwrap_or_else(|error| {
        eprintln!("cuinterpose: unrecoverable state change: {error}");
        std::process::abort();
    })
}

/// The state lock is released around a blocking driver call so other threads can make
/// progress, then reacquired before the result is recorded. The returned guard keeps
/// result recording atomic with checkpoint entry.
pub(crate) fn call_unlocked<T>(
    state: MutexGuard<'static, ProcessState>,
    operation: impl FnOnce() -> Result<T>,
) -> Result<(MutexGuard<'static, ProcessState>, T)> {
    let runtime = must_complete(process_runtime());
    call_unlocked_with(&runtime.state, &RUNTIME_FAILED, state, operation)
}

fn call_unlocked_with<'a, T>(
    mutex: &'a Mutex<ProcessState>,
    failed: &AtomicBool,
    mut state: MutexGuard<'a, ProcessState>,
    operation: impl FnOnce() -> Result<T>,
) -> Result<(MutexGuard<'a, ProcessState>, T)> {
    state.unlocked_driver_calls += 1;
    drop(state);
    let result = operation();
    let mut state = must_complete(
        mutex
            .lock()
            .map_err(|_| Error::Startup("CUDA state mutex poisoned")),
    );
    state.unlocked_driver_calls -= 1;
    if failed.load(Ordering::Acquire) {
        return Err(Error::RuntimeFailed);
    }
    result.map(|value| (state, value))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Barrier;

    #[test]
    fn hook_gate_blocks_new_callers_drains_active_and_wakes_on_resume() {
        let gate = Arc::new(HookGateState::new());
        let failed = Arc::new(AtomicBool::new(false));
        gate.enter_outermost(&failed).unwrap();

        let entered_active = Arc::new(Barrier::new(2));
        let release_active = Arc::new(Barrier::new(2));
        let gate_active = Arc::clone(&gate);
        let failed_active = Arc::clone(&failed);
        let entered_clone = Arc::clone(&entered_active);
        let release_clone = Arc::clone(&release_active);
        let active_worker = std::thread::spawn(move || {
            gate_active.enter_outermost(&failed_active).unwrap();
            entered_clone.wait();
            release_clone.wait();
            gate_active.leave_outermost();
        });
        entered_active.wait();
        gate.leave_outermost();

        // Pause must wait until active_worker leaves, then succeed.
        let gate_pauser = Arc::clone(&gate);
        let failed_pauser = Arc::clone(&failed);
        let pauser =
            std::thread::spawn(move || gate_pauser.pause(&failed_pauser, Duration::from_secs(2)));
        std::thread::sleep(Duration::from_millis(20));
        release_active.wait();
        pauser.join().unwrap().unwrap();
        active_worker.join().unwrap();

        // A new caller while paused must park until resume() opens the gate.
        let parked_done = Arc::new(AtomicBool::new(false));
        let gate_parked = Arc::clone(&gate);
        let failed_parked = Arc::clone(&failed);
        let done_clone = Arc::clone(&parked_done);
        let parked = std::thread::spawn(move || {
            gate_parked.enter_outermost(&failed_parked).unwrap();
            done_clone.store(true, Ordering::Release);
            gate_parked.leave_outermost();
        });
        std::thread::sleep(Duration::from_millis(25));
        assert!(!parked_done.load(Ordering::Acquire));
        gate.resume();
        parked.join().unwrap();
        assert!(parked_done.load(Ordering::Acquire));
    }

    #[test]
    fn pause_hooks_times_out_and_reopens_gate_when_hook_stays_active() {
        let gate = HookGateState::new();
        let failed = AtomicBool::new(false);
        gate.enter_outermost(&failed).unwrap();
        let err = gate.pause(&failed, Duration::from_millis(15)).unwrap_err();
        assert!(matches!(err, Error::Cuda(CUDA_ERROR_NOT_READY)));
        assert_eq!(gate.gate.load(Ordering::SeqCst), GATE_OPEN);
        gate.leave_outermost();
    }

    #[test]
    fn call_unlocked_with_decrements_counter_and_returns_error_on_runtime_failed() {
        let mutex = Mutex::new(ProcessState::new(99));
        let failed = AtomicBool::new(false);
        let guard = mutex.lock().unwrap();
        let result = call_unlocked_with(&mutex, &failed, guard, || {
            failed.store(true, Ordering::Release);
            Ok(42usize)
        });
        assert!(matches!(result, Err(Error::RuntimeFailed)));
        assert_eq!(mutex.lock().unwrap().unlocked_driver_calls, 0);
    }

    #[test]
    fn dead_agent_pause_lease_reopens_gate_only_when_checkpoint_inactive() {
        let gate = Arc::new(HookGateState::new());
        let failed = Arc::new(AtomicBool::new(false));
        gate.pause(&failed, Duration::from_millis(50)).unwrap();
        assert_eq!(gate.gate.load(Ordering::SeqCst), GATE_PAUSED);

        // While checkpoint is active, lease expiry keeps the gate paused.
        let ckpt_active = Arc::new(AtomicBool::new(true));
        let gate_waiter = Arc::clone(&gate);
        let failed_waiter = Arc::clone(&failed);
        let active_waiter = Arc::clone(&ckpt_active);
        let waiter = std::thread::spawn(move || {
            gate_waiter
                .enter_outermost_with_lease(&failed_waiter, 20_000_000, || {
                    active_waiter.load(Ordering::Acquire)
                })
                .unwrap();
            gate_waiter.leave_outermost();
        });

        std::thread::sleep(Duration::from_millis(45));
        assert_eq!(gate.gate.load(Ordering::SeqCst), GATE_PAUSED);

        // Once the checkpoint is inactive (dead agent after PauseHooks), the lease reopens GATE_OPEN.
        ckpt_active.store(false, Ordering::Release);
        waiter.join().unwrap();
        assert_eq!(gate.gate.load(Ordering::SeqCst), GATE_OPEN);
    }
}
