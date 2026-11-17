// SPDX-FileCopyrightText: Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

//! Self-contained anonymous-`mmap` slab allocator for `libcuinterpose_core.so`.
//!
//! During a Spot preemption checkpoint, application threads in the target process are
//! frozen via `PTRACE_SEIZE` + `PTRACE_INTERRUPT` while `cuinterpose-coordinator`
//! drives control-socket RPCs (`Inspect`, `BeginCheckpoint`, `PrepareMulticast`,
//! `SaveSidecarAllocations`) inside the live process. Any Rust heap allocation or
//! deallocation routed through glibc's `ptmalloc2` (`malloc` / `free` / `realloc`)
//! could contend indefinitely with an application C++/Python thread stopped mid-`malloc`
//! on a shared `malloc_state` arena lock.
//!
//! `MmapAllocator` backs all Rust allocations inside `libcuinterpose_core.so` with
//! private anonymous `mmap` slabs (`MAP_PRIVATE | MAP_ANONYMOUS`, without
//! `MADV_DONTDUMP` so CRIU captures and restores `ProcessState` seamlessly):
//! - Small/medium allocations (`<= 32 KiB` with `align <= page_size`) are served from
//!   `2 MiB` slabs and recycled through intrusive per-size-class freelists without
//!   calling `munmap`, keeping VMA count minimal for CRIU.
//! - Large or over-aligned allocations (`> 32 KiB` or `align > page_size`) map and
//!   unmap page-aligned anonymous regions directly without taking the slab lock.
//! - No syscalls execute while holding the slab lock, and `PauseHooks` drains all
//!   in-flight shim hooks before `PTRACE_SEIZE`. A `pthread_atfork` child hook and
//!   bounded futex wait (`2s`) protect forked children and transient contention
//!   without permanently poisoning the slab allocator.

use std::alloc::{GlobalAlloc, Layout};
use std::cell::UnsafeCell;
use std::ptr::{self, NonNull};
use std::sync::atomic::{AtomicPtr, AtomicU32, AtomicUsize, Ordering};

const MIN_CLASS_SHIFT: u32 = 5; // 32B
const MAX_CLASS_SHIFT: u32 = 15; // 32 KiB
const NUM_CLASSES: usize = (MAX_CLASS_SHIFT - MIN_CLASS_SHIFT + 1) as usize;
const MAX_SLAB_ALLOC: usize = 1usize << MAX_CLASS_SHIFT;
const SLAB_SIZE: usize = 2 * 1024 * 1024; // 2 MiB
const SLAB_DIR_ENTRIES_PER_PAGE: usize = 127;

const LOCK_UNLOCKED: u32 = 0;
const LOCK_LOCKED: u32 = 1;
const LOCK_CONTENDED: u32 = 2;
const DEFAULT_LOCK_WAIT_STEPS: u32 = 400; // 400 x 5ms = 2s
const FUTEX_WAIT_PRIVATE: libc::c_int = libc::FUTEX_WAIT | libc::FUTEX_PRIVATE_FLAG;
const FUTEX_WAKE_PRIVATE: libc::c_int = libc::FUTEX_WAKE | libc::FUTEX_PRIVATE_FLAG;

static ATFORK_REGISTERED: AtomicU32 = AtomicU32::new(0);

#[global_allocator]
static GLOBAL_MMAP_ALLOCATOR: MmapAllocator = MmapAllocator::new();

extern "C" fn reset_global_allocator_after_fork() {
    GLOBAL_MMAP_ALLOCATOR.reset_in_forked_child_if_locked();
}

fn ensure_atfork_registered() {
    if ATFORK_REGISTERED.load(Ordering::Acquire) == 2 {
        return;
    }
    if ATFORK_REGISTERED
        .compare_exchange(0, 1, Ordering::AcqRel, Ordering::Acquire)
        .is_ok()
    {
        // SAFETY: `reset_global_allocator_after_fork` is async-signal-safe,
        // allocation-free, and touches only atomics/static memory in the child.
        let rc =
            unsafe { libc::pthread_atfork(None, None, Some(reset_global_allocator_after_fork)) };
        if rc == 0 {
            ATFORK_REGISTERED.store(2, Ordering::Release);
        } else {
            ATFORK_REGISTERED.store(0, Ordering::Release);
        }
    }
}

#[repr(C)]
struct SlabRangeEntry {
    start: AtomicUsize,
    end: AtomicUsize,
}

#[repr(C)]
struct SlabDirPage {
    next: AtomicPtr<SlabDirPage>,
    entries: [SlabRangeEntry; SLAB_DIR_ENTRIES_PER_PAGE],
}

#[repr(C)]
struct FreeNode {
    next: *mut FreeNode,
}

#[repr(C)]
#[derive(Clone, Copy)]
struct OverAlignedHeader {
    raw_ptr: *mut u8,
    raw_len: usize,
}

struct SlabState {
    slab_cur: usize,
    slab_end: usize,
    free_lists: [*mut FreeNode; NUM_CLASSES],
}

impl SlabState {
    const fn new() -> Self {
        Self {
            slab_cur: 0,
            slab_end: 0,
            free_lists: [ptr::null_mut(); NUM_CLASSES],
        }
    }

    fn pop_or_carve(&mut self, class_idx: usize, page_size: usize) -> Option<NonNull<u8>> {
        let head = self.free_lists[class_idx];
        if !head.is_null() {
            // SAFETY: Every node pushed to `free_lists[class_idx]` is a valid, uniquely
            // owned slab slot of at least 32 bytes aligned to `>= align_of::<FreeNode>()`.
            self.free_lists[class_idx] = unsafe { (*head).next };
            return NonNull::new(head.cast::<u8>());
        }

        if self.slab_cur == 0 {
            return None;
        }
        let class_size = class_size_for(class_idx);
        let align_req = class_size.min(page_size);
        let aligned = align_up_pow2(self.slab_cur, align_req)?;
        let next_cur = aligned.checked_add(class_size)?;
        if next_cur > self.slab_end {
            return None;
        }
        self.slab_cur = next_cur;
        NonNull::new(aligned as *mut u8)
    }

    fn donate_remaining_tail(&mut self, page_size: usize) {
        if self.slab_cur == 0 || self.slab_cur >= self.slab_end {
            return;
        }
        let min_size = 1usize << MIN_CLASS_SHIFT;
        while let Some(cur) = align_up_pow2(self.slab_cur, min_size) {
            if cur.saturating_add(min_size) > self.slab_end {
                break;
            }
            let rem = self.slab_end - cur;
            let mut chosen = 0usize;
            for idx in (0..NUM_CLASSES).rev() {
                let csize = class_size_for(idx);
                let calign = csize.min(page_size);
                if csize <= rem && (cur & (calign - 1)) == 0 {
                    chosen = idx;
                    break;
                }
            }
            let csize = class_size_for(chosen);
            let node = cur as *mut FreeNode;
            // SAFETY: `[cur, cur + csize)` lies within the owned anonymous `mmap` slab,
            // `csize >= 32 >= size_of::<FreeNode>()`, and `cur` is at least 32-byte aligned.
            unsafe {
                ptr::write(
                    node,
                    FreeNode {
                        next: self.free_lists[chosen],
                    },
                );
            }
            self.free_lists[chosen] = node;
            self.slab_cur = cur + csize;
        }
    }
}

struct ArenaLock {
    state: AtomicU32,
}

impl ArenaLock {
    const fn new() -> Self {
        Self {
            state: AtomicU32::new(LOCK_UNLOCKED),
        }
    }

    fn try_lock_bounded(&self, max_wait_steps: u32) -> bool {
        if self
            .state
            .compare_exchange(
                LOCK_UNLOCKED,
                LOCK_LOCKED,
                Ordering::Acquire,
                Ordering::Relaxed,
            )
            .is_ok()
        {
            return true;
        }

        for _ in 0..64 {
            if self.state.load(Ordering::Relaxed) == LOCK_UNLOCKED
                && self
                    .state
                    .compare_exchange_weak(
                        LOCK_UNLOCKED,
                        LOCK_LOCKED,
                        Ordering::Acquire,
                        Ordering::Relaxed,
                    )
                    .is_ok()
            {
                return true;
            }
            std::hint::spin_loop();
        }

        let step_ts = libc::timespec {
            tv_sec: 0,
            tv_nsec: 5_000_000,
        };
        for _ in 0..max_wait_steps {
            if self.state.swap(LOCK_CONTENDED, Ordering::Acquire) == LOCK_UNLOCKED {
                return true;
            }
            // SAFETY: `self.state` is a valid aligned `u32` word in static/owned memory
            // and `step_ts` lives on the current stack frame for the duration of the syscall.
            let _ = unsafe {
                libc::syscall(
                    libc::SYS_futex,
                    self.state.as_ptr(),
                    FUTEX_WAIT_PRIVATE,
                    LOCK_CONTENDED,
                    &raw const step_ts,
                    ptr::null::<u32>(),
                    0u32,
                )
            };
        }

        self.state.swap(LOCK_CONTENDED, Ordering::Acquire) == LOCK_UNLOCKED
    }

    fn unlock(&self) {
        if self.state.swap(LOCK_UNLOCKED, Ordering::Release) == LOCK_CONTENDED {
            // SAFETY: `self.state` is a valid aligned `u32` futex word.
            let _ = unsafe {
                libc::syscall(
                    libc::SYS_futex,
                    self.state.as_ptr(),
                    FUTEX_WAKE_PRIVATE,
                    1i32,
                    ptr::null::<libc::timespec>(),
                    ptr::null::<u32>(),
                    0u32,
                )
            };
        }
    }
}

pub(crate) struct MmapAllocator {
    lock: ArenaLock,
    lock_wait_steps: AtomicU32,
    page_size_cache: AtomicUsize,
    slab_dir_head: AtomicPtr<SlabDirPage>,
    state: UnsafeCell<SlabState>,
}

// SAFETY: `state` is accessed exclusively while holding `self.lock` (or in a
// single-threaded post-`fork` child handler before other threads exist), and
// `slab_dir_head` is synchronized with `Acquire`/`Release` atomics.
unsafe impl Send for MmapAllocator {}
unsafe impl Sync for MmapAllocator {}

const _: fn() = || {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<MmapAllocator>();
};

struct SlabGuard<'a> {
    alloc: &'a MmapAllocator,
}

impl<'a> SlabGuard<'a> {
    fn state_mut(&mut self) -> &mut SlabState {
        // SAFETY: `SlabGuard` holds exclusive ownership of `self.alloc.lock`.
        unsafe { &mut *self.alloc.state.get() }
    }
}

impl Drop for SlabGuard<'_> {
    fn drop(&mut self) {
        self.alloc.lock.unlock();
    }
}

impl MmapAllocator {
    pub(crate) const fn new() -> Self {
        Self {
            lock: ArenaLock::new(),
            lock_wait_steps: AtomicU32::new(DEFAULT_LOCK_WAIT_STEPS),
            page_size_cache: AtomicUsize::new(0),
            slab_dir_head: AtomicPtr::new(ptr::null_mut()),
            state: UnsafeCell::new(SlabState::new()),
        }
    }

    fn reset_in_forked_child_if_locked(&self) {
        if self.lock.state.load(Ordering::Relaxed) != LOCK_UNLOCKED {
            // SAFETY: In a forked child right after `fork()`, only the calling thread
            // exists. Discarding any partially mutated parent `SlabState` while keeping
            // `slab_dir_head` intact guarantees sound freelist reuse and zero deadlock.
            unsafe {
                ptr::write(self.state.get(), SlabState::new());
            }
            self.lock.state.store(LOCK_UNLOCKED, Ordering::Release);
        }
    }

    fn page_size(&self) -> usize {
        let cached = self.page_size_cache.load(Ordering::Relaxed);
        if cached != 0 {
            return cached;
        }
        // SAFETY: `sysconf(_SC_PAGESIZE)` is thread-safe and allocation-free.
        let raw = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
        let resolved = if raw > 0 && (raw as usize).is_power_of_two() {
            raw as usize
        } else {
            4096
        };
        self.page_size_cache.store(resolved, Ordering::Relaxed);
        resolved
    }

    fn lock_slab(&self) -> Option<SlabGuard<'_>> {
        let steps = self.lock_wait_steps.load(Ordering::Relaxed);
        if self.lock.try_lock_bounded(steps) {
            Some(SlabGuard { alloc: self })
        } else {
            None
        }
    }

    fn slab_dir_has_free_slot(&self) -> bool {
        let mut page = self.slab_dir_head.load(Ordering::Acquire);
        while !page.is_null() {
            // SAFETY: Directory pages remain mapped for the lifetime of `self`.
            let page_ref = unsafe { &*page };
            let next = page_ref.next.load(Ordering::Acquire);
            if next.is_null() {
                return page_ref
                    .entries
                    .last()
                    .is_some_and(|last| last.start.load(Ordering::Acquire) == 0);
            }
            page = next;
        }
        false
    }

    fn record_slab_locked(
        &self,
        start: usize,
        end: usize,
        spare_dir_page: &mut Option<NonNull<u8>>,
    ) -> bool {
        let mut prev_tail: *mut SlabDirPage = ptr::null_mut();
        let mut cur = self.slab_dir_head.load(Ordering::Acquire);
        while !cur.is_null() {
            // SAFETY: `self.lock` serializes writers and directory pages are never unmapped.
            let page_ref = unsafe { &*cur };
            for entry in &page_ref.entries {
                if entry.start.load(Ordering::Relaxed) == 0 {
                    entry.end.store(end, Ordering::Release);
                    entry.start.store(start, Ordering::Release);
                    return true;
                }
            }
            prev_tail = cur;
            cur = page_ref.next.load(Ordering::Acquire);
        }

        let Some(raw_page) = spare_dir_page.take() else {
            return false;
        };
        let new_page = raw_page.as_ptr().cast::<SlabDirPage>();
        // SAFETY: `raw_page` is a fresh zero-filled page of size `>= size_of::<SlabDirPage>()`.
        let new_ref = unsafe { &*new_page };
        new_ref.entries[0].end.store(end, Ordering::Release);
        new_ref.entries[0].start.store(start, Ordering::Release);
        if prev_tail.is_null() {
            self.slab_dir_head.store(new_page, Ordering::Release);
        } else {
            // SAFETY: `prev_tail` is a valid `SlabDirPage` under `self.lock`.
            unsafe {
                (*prev_tail).next.store(new_page, Ordering::Release);
            }
        }
        true
    }

    fn is_in_slab(&self, addr: usize) -> bool {
        if addr == 0 {
            return false;
        }
        let mut page = self.slab_dir_head.load(Ordering::Acquire);
        while !page.is_null() {
            // SAFETY: Directory pages remain mapped for the lifetime of `self`.
            let page_ref = unsafe { &*page };
            for entry in &page_ref.entries {
                let start = entry.start.load(Ordering::Acquire);
                if start == 0 {
                    break;
                }
                let end = entry.end.load(Ordering::Relaxed);
                if (start..end).contains(&addr) {
                    return true;
                }
            }
            page = page_ref.next.load(Ordering::Acquire);
        }
        false
    }

    fn size_class(&self, layout: Layout, page_size: usize) -> Option<usize> {
        if layout.align() > page_size {
            return None;
        }
        let req = layout
            .size()
            .max(layout.align())
            .max(1usize << MIN_CLASS_SHIFT);
        if req > MAX_SLAB_ALLOC {
            return None;
        }
        let pow2 = req.checked_next_power_of_two()?;
        if pow2 > MAX_SLAB_ALLOC {
            return None;
        }
        Some((pow2.trailing_zeros() - MIN_CLASS_SHIFT) as usize)
    }

    fn alloc_slab(&self, class_idx: usize, page_size: usize) -> Option<NonNull<u8>> {
        if std::ptr::eq(self, &GLOBAL_MMAP_ALLOCATOR) {
            ensure_atfork_registered();
        }
        {
            let mut guard = self.lock_slab()?;
            if let Some(ptr) = guard.state_mut().pop_or_carve(class_idx, page_size) {
                return Some(ptr);
            }
        }

        // Map the new 2 MiB slab (and optional directory page) outside `self.lock`
        // so zero syscalls execute while holding the arena lock.
        let slab_len = align_up_pow2(SLAB_SIZE, page_size)?;
        let dir_page_len = align_up_pow2(size_of::<SlabDirPage>(), page_size)?;
        let new_slab = mmap_anonymous(slab_len)?;
        let mut spare_dir_page = if self.slab_dir_has_free_slot() {
            None
        } else {
            mmap_anonymous(dir_page_len)
        };

        let mut unused_slab: Option<NonNull<u8>> = None;
        let result = if let Some(mut guard) = self.lock_slab() {
            let state = guard.state_mut();
            if let Some(existing) = state.pop_or_carve(class_idx, page_size) {
                unused_slab = Some(new_slab);
                Some(existing)
            } else {
                let base = new_slab.as_ptr() as usize;
                let end = base + slab_len;
                if self.record_slab_locked(base, end, &mut spare_dir_page) {
                    state.donate_remaining_tail(page_size);
                    let class_size = class_size_for(class_idx);
                    state.slab_cur = base + class_size;
                    state.slab_end = end;
                    Some(new_slab)
                } else {
                    unused_slab = Some(new_slab);
                    None
                }
            }
        } else {
            unused_slab = Some(new_slab);
            None
        };

        if let Some(unused) = unused_slab {
            munmap_region(unused.as_ptr(), slab_len);
        }
        if let Some(unused_dir) = spare_dir_page {
            munmap_region(unused_dir.as_ptr(), dir_page_len);
        }
        result
    }
}

#[inline]
const fn class_size_for(class_idx: usize) -> usize {
    1usize << (MIN_CLASS_SHIFT + class_idx as u32)
}

#[inline]
const fn align_up_pow2(val: usize, align: usize) -> Option<usize> {
    debug_assert!(align.is_power_of_two());
    match val.checked_add(align - 1) {
        Some(sum) => Some(sum & !(align - 1)),
        None => None,
    }
}

fn mmap_anonymous(len: usize) -> Option<NonNull<u8>> {
    if len == 0 {
        return None;
    }
    // SAFETY: Anonymous private mapping with fd = -1 and offset = 0 does not touch
    // any existing address range or glibc heap structures.
    let ptr = unsafe {
        libc::mmap(
            ptr::null_mut(),
            len,
            libc::PROT_READ | libc::PROT_WRITE,
            libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
            -1,
            0,
        )
    };
    if ptr == libc::MAP_FAILED {
        None
    } else {
        NonNull::new(ptr.cast::<u8>())
    }
}

fn munmap_region(ptr: *mut u8, len: usize) {
    if !ptr.is_null() && len > 0 {
        // SAFETY: Callers pass exact `(base, len)` pairs previously returned by `mmap_anonymous`.
        let _ = unsafe { libc::munmap(ptr.cast::<libc::c_void>(), len) };
    }
}

fn alloc_direct_mmap(layout: Layout, page_size: usize) -> (*mut u8, bool) {
    let size = layout.size().max(1);
    let align = layout.align();
    if align <= page_size {
        let Some(map_len) = align_up_pow2(size, page_size) else {
            return (ptr::null_mut(), false);
        };
        return match mmap_anonymous(map_len) {
            Some(ptr) => (ptr.as_ptr(), true),
            None => (ptr::null_mut(), false),
        };
    }

    let Some(total) = size
        .checked_add(align)
        .and_then(|v| v.checked_add(page_size))
        .and_then(|v| align_up_pow2(v, page_size))
    else {
        return (ptr::null_mut(), false);
    };
    let Some(raw) = mmap_anonymous(total) else {
        return (ptr::null_mut(), false);
    };
    let raw_addr = raw.as_ptr() as usize;
    let Some(user_addr) = align_up_pow2(raw_addr + page_size, align) else {
        munmap_region(raw.as_ptr(), total);
        return (ptr::null_mut(), false);
    };
    let hdr_ptr = (user_addr - size_of::<OverAlignedHeader>()) as *mut OverAlignedHeader;
    // SAFETY: `user_addr >= raw_addr + page_size` and `page_size >= 4096 >= size_of::<OverAlignedHeader>()`,
    // and `align > page_size` is a power of two so `hdr_ptr` is suitably aligned and writable.
    unsafe {
        ptr::write(
            hdr_ptr,
            OverAlignedHeader {
                raw_ptr: raw.as_ptr(),
                raw_len: total,
            },
        );
    }
    (user_addr as *mut u8, true)
}

fn dealloc_direct_mmap(ptr: *mut u8, layout: Layout, page_size: usize) {
    if ptr.is_null() {
        return;
    }
    if layout.align() <= page_size {
        if let Some(map_len) = align_up_pow2(layout.size().max(1), page_size) {
            munmap_region(ptr, map_len);
        }
        return;
    }
    // SAFETY: Over-aligned allocations stored `OverAlignedHeader` immediately preceding `ptr`.
    let hdr = unsafe {
        let hdr_ptr = ptr
            .sub(size_of::<OverAlignedHeader>())
            .cast::<OverAlignedHeader>();
        ptr::read(hdr_ptr)
    };
    munmap_region(hdr.raw_ptr, hdr.raw_len);
}

fn direct_fallback_layout(layout: Layout, class_idx: Option<usize>, page_size: usize) -> Layout {
    if let Some(idx) = class_idx {
        let csize = class_size_for(idx);
        let align = layout.align().max(csize.min(page_size));
        if let Ok(promoted) = Layout::from_size_align(csize, align) {
            return promoted;
        }
    }
    layout
}

unsafe impl GlobalAlloc for MmapAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let page_size = self.page_size();
        let class_idx = self.size_class(layout, page_size);
        if let Some(idx) = class_idx
            && let Some(ptr) = self.alloc_slab(idx, page_size)
        {
            return ptr.as_ptr();
        }
        alloc_direct_mmap(
            direct_fallback_layout(layout, class_idx, page_size),
            page_size,
        )
        .0
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let page_size = self.page_size();
        let class_idx = self.size_class(layout, page_size);
        if let Some(idx) = class_idx
            && let Some(ptr) = self.alloc_slab(idx, page_size)
        {
            // SAFETY: `alloc_slab` returned a writable region of at least `layout.size()` bytes.
            unsafe {
                ptr::write_bytes(ptr.as_ptr(), 0, layout.size());
            }
            return ptr.as_ptr();
        }
        // Fresh `MAP_ANONYMOUS` pages from `alloc_direct_mmap` are already zero-filled by Linux.
        let fallback_layout = direct_fallback_layout(layout, class_idx, page_size);
        let (ptr, fresh_mmap) = alloc_direct_mmap(fallback_layout, page_size);
        if !ptr.is_null() && !fresh_mmap {
            // SAFETY: `ptr` is valid for at least `layout.size()` bytes.
            unsafe {
                ptr::write_bytes(ptr, 0, layout.size());
            }
        }
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        if ptr.is_null() {
            return;
        }
        let page_size = self.page_size();
        let class_idx = self.size_class(layout, page_size);
        if let Some(idx) = class_idx
            && self.is_in_slab(ptr as usize)
        {
            if let Some(mut guard) = self.lock_slab() {
                let state = guard.state_mut();
                let node = ptr.cast::<FreeNode>();
                // SAFETY: `ptr` belongs to a 2 MiB slab of `self` (`>= 32` bytes,
                // aligned to `>= align_of::<FreeNode>()`), and the caller guarantees
                // exclusive ownership.
                unsafe {
                    ptr::write(
                        node,
                        FreeNode {
                            next: state.free_lists[idx],
                        },
                    );
                }
                state.free_lists[idx] = node;
            }
            return;
        }
        dealloc_direct_mmap(
            ptr,
            direct_fallback_layout(layout, class_idx, page_size),
            page_size,
        );
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let Some(new_layout) = Layout::from_size_align(new_size, layout.align()).ok() else {
            return ptr::null_mut();
        };
        let page_size = self.page_size();
        let old_class = self.size_class(layout, page_size);
        let new_class = self.size_class(new_layout, page_size);
        if old_class.is_some() && old_class == new_class {
            return ptr;
        }

        // SAFETY: `new_layout` was validated via `Layout::from_size_align`.
        let new_ptr = unsafe { self.alloc(new_layout) };
        if !new_ptr.is_null() {
            let copy_len = layout.size().min(new_size);
            if copy_len > 0 {
                // SAFETY: `ptr` and `new_ptr` are non-overlapping valid allocations.
                unsafe {
                    ptr::copy_nonoverlapping(ptr, new_ptr, copy_len);
                }
            }
            // SAFETY: `ptr` was allocated with `layout` and is now replaced by `new_ptr`.
            unsafe {
                self.dealloc(ptr, layout);
            }
        }
        new_ptr
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    use std::sync::{Arc, Barrier};
    use std::thread;

    #[test]
    fn slab_reuses_freed_slots_and_preserves_alignment() {
        let alloc = MmapAllocator::new();
        for &align in &[1usize, 8, 16, 32, 64, 128, 256, 512, 1024, 4096, 65536] {
            for &size in &[1usize, 24, 32, 96, 512, 4096, 16384, 32768, 131072] {
                let layout = Layout::from_size_align(size, align).unwrap();
                let p1 = unsafe { alloc.alloc_zeroed(layout) };
                assert!(!p1.is_null());
                assert_eq!((p1 as usize) % align, 0);
                let slice = unsafe { std::slice::from_raw_parts_mut(p1, size) };
                assert!(slice.iter().all(|&b| b == 0));
                slice.fill(0xA5);

                if alloc.size_class(layout, alloc.page_size()).is_some() {
                    unsafe { alloc.dealloc(p1, layout) };
                    let p2 = unsafe { alloc.alloc(layout) };
                    assert_eq!(p1, p2, "expected LIFO freelist reuse for {layout:?}");
                    unsafe { alloc.dealloc(p2, layout) };
                } else {
                    unsafe { alloc.dealloc(p1, layout) };
                }
            }
        }
    }

    #[test]
    fn realloc_preserves_bytes_across_class_transitions() {
        let alloc = MmapAllocator::new();
        let l1 = Layout::from_size_align(20, 8).unwrap();
        let p1 = unsafe { alloc.alloc(l1) };
        assert!(!p1.is_null());
        unsafe {
            for i in 0..20u8 {
                *p1.add(usize::from(i)) = i + 1;
            }
        }
        // Same 32B class: in-place O(1) realloc.
        let p2 = unsafe { alloc.realloc(p1, l1, 30) };
        assert_eq!(p1, p2);
        let l2 = Layout::from_size_align(30, 8).unwrap();

        // Grow across slab classes -> > 32 KiB direct mmap -> shrink back into slab.
        let p3 = unsafe { alloc.realloc(p2, l2, 96 * 1024) };
        assert!(!p3.is_null());
        for i in 0..20u8 {
            assert_eq!(unsafe { *p3.add(usize::from(i)) }, i + 1);
        }
        let l3 = Layout::from_size_align(96 * 1024, 8).unwrap();
        let p4 = unsafe { alloc.realloc(p3, l3, 64) };
        assert!(!p4.is_null());
        for i in 0..20u8 {
            assert_eq!(unsafe { *p4.add(usize::from(i)) }, i + 1);
        }
        let l4 = Layout::from_size_align(64, 8).unwrap();
        unsafe { alloc.dealloc(p4, l4) };
    }

    #[test]
    fn concurrent_threads_churn_btreemaps_and_vectors_cleanly() {
        let barrier = Arc::new(Barrier::new(8));
        let mut handles = Vec::new();
        for tid in 0..8usize {
            let b = Arc::clone(&barrier);
            handles.push(thread::spawn(move || {
                b.wait();
                let mut map = BTreeMap::new();
                for i in 0..1000usize {
                    let key = tid * 10_000 + i;
                    map.insert(key, vec![(key & 0xff) as u8; (i % 97) + 1]);
                }
                for i in (0..1000usize).step_by(2) {
                    let key = tid * 10_000 + i;
                    let removed = map.remove(&key).unwrap();
                    assert_eq!(removed[0], (key & 0xff) as u8);
                }
                assert_eq!(map.len(), 500);
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
    }

    #[test]
    fn lock_timeout_falls_back_to_direct_mmap_without_permanent_poison_or_freelist_mix() {
        let alloc = Arc::new(MmapAllocator::new());
        alloc.lock_wait_steps.store(3, Ordering::Relaxed);

        // Prime one slab while unlocked so `slab_dir_head` is populated.
        let layout = Layout::from_size_align(20, 8).unwrap();
        let slab_ptr = unsafe { alloc.alloc_zeroed(layout) };
        assert!(!slab_ptr.is_null());
        assert!(alloc.is_in_slab(slab_ptr as usize));

        // Simulate transient contention / stuck lock: small allocation must fall back
        // to `alloc_direct_mmap` with promoted class capacity (`ALLOC-2`), NOT be marked
        // as slab-owned (`ALLOC-3`), support in-place and cross-class `realloc`, and
        // unmap cleanly on `dealloc` even after the lock is released!
        alloc.lock.state.store(LOCK_LOCKED, Ordering::SeqCst);
        let fallback_ptr = unsafe { alloc.alloc_zeroed(layout) };
        assert!(!fallback_ptr.is_null());
        assert!(!alloc.is_in_slab(fallback_ptr as usize));
        unsafe {
            ptr::write_bytes(fallback_ptr, 0x5A, 20);
        }
        let same_class = unsafe { alloc.realloc(fallback_ptr, layout, 30) };
        assert_eq!(same_class, fallback_ptr);
        unsafe {
            // Byte 29 lies beyond the original 20B request; `direct_fallback_layout`
            // guarantees the full 32B class size is writable.
            *same_class.add(29) = 0xCC;
        }
        let l30 = Layout::from_size_align(30, 8).unwrap();

        // Release the lock: `dealloc` of `same_class` must NOT push the direct-mmap
        // pointer onto the slab freelist, and subsequent allocations must resume using
        // the slab allocator (`ALLOC-1` + `ALLOC-3`).
        alloc.lock.state.store(LOCK_UNLOCKED, Ordering::SeqCst);
        unsafe {
            alloc.dealloc(same_class, l30);
        }
        let next_slab_ptr = unsafe { alloc.alloc(l30) };
        assert!(!next_slab_ptr.is_null());
        assert!(
            alloc.is_in_slab(next_slab_ptr as usize),
            "allocator must recover from transient lock timeout without permanent poisoning"
        );
        unsafe {
            alloc.dealloc(next_slab_ptr, l30);
            alloc.dealloc(slab_ptr, layout);
        }
    }
}
