// Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

//! Pre-graph carrier promotions demote back to native CUDA checkpoint/restore once any
//! `cuGraphInstantiate*` call executes in the process (``).

use cuinterpose_gpu_tests::loader::{cast, dlopen, in_frontend, symbol};
use cuinterpose_gpu_tests::process::{self, Options, channel, spawn_with};
use cuinterpose_gpu_tests::sys::{CUdeviceptr, CUresult};
use cuinterpose_gpu_tests::{cu, cuda, shim};
use cuinterpose_protocol::Record;
use std::ffi::{c_int, c_uint, c_void};

const TENSOR_BYTES: usize = 16 << 20;
const INITIAL_PATTERN: u32 = 0x1357_2468;
const GRAPH_PATTERN: u32 = 0xCAFE_BABE;
const CU_STREAM_NON_BLOCKING: c_uint = 1;
const CU_STREAM_CAPTURE_MODE_GLOBAL: c_int = 0;

type CuStreamCreate = unsafe extern "C" fn(*mut *mut c_void, c_uint) -> CUresult;
type CuStreamBeginCaptureV2 = unsafe extern "C" fn(*mut c_void, c_int) -> CUresult;
type CuMemsetD32Async = unsafe extern "C" fn(CUdeviceptr, u32, usize, *mut c_void) -> CUresult;
type CuStreamEndCapture = unsafe extern "C" fn(*mut c_void, *mut *mut c_void) -> CUresult;
type CuGraphInstantiateWithFlags =
    unsafe extern "C" fn(*mut *mut c_void, *mut c_void, u64) -> CUresult;
type CuGraphLaunch = unsafe extern "C" fn(*mut c_void, *mut c_void) -> CUresult;
type CuStreamSynchronize = unsafe extern "C" fn(*mut c_void) -> CUresult;
type CuGraphExecDestroy = unsafe extern "C" fn(*mut c_void) -> CUresult;
type CuGraphDestroy = unsafe extern "C" fn(*mut c_void) -> CUresult;
type CuStreamDestroyV2 = unsafe extern "C" fn(*mut c_void) -> CUresult;

#[test]
fn pre_graph_allocation_demotes_carrier_on_cuda_graph_instantiate_and_relaunches() {
    if process::role().as_deref() == Some("graph_worker") {
        return graph_worker();
    }

    let options = Options::default().env("CUINTERPOSE_CARRIERS_FOR_ALL", "1");
    let child = spawn_with("graph_worker", options);
    assert_eq!(child.recv::<String>(), "allocated");

    let pre_graph_records = shim::records(child.pid());
    let pre_graph_allocations: Vec<_> = pre_graph_records
        .iter()
        .filter(|record| matches!(record, Record::Allocation { .. }))
        .collect();
    let [
        Record::Allocation {
            peer_access_granted: pre_graph_carrier,
            ..
        },
    ] = &pre_graph_allocations[..]
    else {
        panic!("expected single 16 MiB pre-graph allocation record, got {pre_graph_allocations:?}");
    };
    assert!(
        *pre_graph_carrier,
        "16 MiB allocation before cuGraphInstantiate must initially report host-carrier promotion"
    );

    child.send(&"instantiate");
    assert_eq!(child.recv::<String>(), "ready");

    let manifest = shim::checkpoint(&[child.pid()], true);
    let allocations: Vec<_> = manifest[&child.pid()]
        .iter()
        .filter(|record| matches!(record, Record::Allocation { .. }))
        .collect();
    let [
        Record::Allocation {
            size,
            shared,
            peer_access_granted,
            ..
        },
    ] = &allocations[..]
    else {
        panic!("expected single 16 MiB allocation record, got {allocations:?}");
    };
    assert_eq!(*size, TENSOR_BYTES as u64);
    assert!(!*shared);
    assert!(
        !*peer_access_granted,
        "pre-graph allocation must be demoted from host carrier once cuGraphInstantiate runs"
    );

    child.send(&"restored");
    child.wait();
}

fn graph_worker() {
    cuda::primary_contexts(1);

    // Allocate 16 MiB (>= 2 MiB carrier threshold) BEFORE cuGraphInstantiate so
    // CUINTERPOSE_CARRIERS_FOR_ALL=1 initially sets promoted_for_carrier = true.
    let tensor = cuda::malloc(TENSOR_BYTES);
    let word_count = TENSOR_BYTES / size_of::<u32>();
    let init_words = vec![INITIAL_PATTERN; word_count];
    cuda::write_bytes(tensor, bytemuck_u32_bytes(&init_words));
    assert_eq!(cuda::read_u32(tensor), INITIAL_PATTERN);

    channel().send(&"allocated");
    assert_eq!(channel().recv::<String>(), "instantiate");

    let driver = dlopen(c"libcuda.so.1", libc::RTLD_NOW | libc::RTLD_LOCAL);
    let graph_instantiate_ptr = symbol(driver, c"cuGraphInstantiateWithFlags");
    in_frontend(graph_instantiate_ptr, c"cuGraphInstantiateWithFlags");
    let graph_instantiate: CuGraphInstantiateWithFlags = cast(graph_instantiate_ptr);
    let stream_create: CuStreamCreate = cast(symbol(driver, c"cuStreamCreate"));
    let begin_capture: CuStreamBeginCaptureV2 = cast(symbol(driver, c"cuStreamBeginCapture_v2"));
    let memset_async: CuMemsetD32Async = cast(symbol(driver, c"cuMemsetD32Async"));
    let end_capture: CuStreamEndCapture = cast(symbol(driver, c"cuStreamEndCapture"));
    let graph_launch: CuGraphLaunch = cast(symbol(driver, c"cuGraphLaunch"));
    let stream_sync: CuStreamSynchronize = cast(symbol(driver, c"cuStreamSynchronize"));
    let graph_exec_destroy: CuGraphExecDestroy = cast(symbol(driver, c"cuGraphExecDestroy"));
    let graph_destroy: CuGraphDestroy = cast(symbol(driver, c"cuGraphDestroy"));
    let stream_destroy: CuStreamDestroyV2 = cast(symbol(driver, c"cuStreamDestroy_v2"));

    let mut stream = std::ptr::null_mut();
    assert_eq!(
        unsafe { stream_create(&mut stream, CU_STREAM_NON_BLOCKING) },
        CUresult::CUDA_SUCCESS
    );
    assert_eq!(
        unsafe { begin_capture(stream, CU_STREAM_CAPTURE_MODE_GLOBAL) },
        CUresult::CUDA_SUCCESS
    );
    assert_eq!(
        unsafe { memset_async(tensor, GRAPH_PATTERN, word_count, stream) },
        CUresult::CUDA_SUCCESS
    );
    let mut graph = std::ptr::null_mut();
    assert_eq!(
        unsafe { end_capture(stream, &mut graph) },
        CUresult::CUDA_SUCCESS
    );
    let mut graph_exec = std::ptr::null_mut();
    assert_eq!(
        unsafe { graph_instantiate(&mut graph_exec, graph, 0) },
        CUresult::CUDA_SUCCESS
    );
    assert_eq!(unsafe { stream_sync(stream) }, CUresult::CUDA_SUCCESS);

    channel().send(&"ready");
    assert_eq!(channel().recv::<String>(), "restored");

    // Re-launch the instantiated CUDA graph after native CUDA restore and verify every
    // element at the start, middle, and end of the 16 MiB tensor was updated in place.
    assert_eq!(
        unsafe { graph_launch(graph_exec, stream) },
        CUresult::CUDA_SUCCESS
    );
    assert_eq!(unsafe { stream_sync(stream) }, CUresult::CUDA_SUCCESS);

    for offset_words in [0usize, word_count / 2, word_count - 1] {
        let addr = tensor + (offset_words * size_of::<u32>()) as u64;
        assert_eq!(
            cuda::read_u32(addr),
            GRAPH_PATTERN,
            "mismatch at word {offset_words}"
        );
    }

    assert_eq!(
        unsafe { graph_exec_destroy(graph_exec) },
        CUresult::CUDA_SUCCESS
    );
    assert_eq!(unsafe { graph_destroy(graph) }, CUresult::CUDA_SUCCESS);
    assert_eq!(unsafe { stream_destroy(stream) }, CUresult::CUDA_SUCCESS);
    cu!(cuMemFree_v2(tensor));
}

fn bytemuck_u32_bytes(words: &[u32]) -> &[u8] {
    let byte_len = std::mem::size_of_val(words);
    // SAFETY: u32 has no padding and u8 alignment is 1.
    unsafe { std::slice::from_raw_parts(words.as_ptr().cast::<u8>(), byte_len) }
}
