// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES.
// Modifications Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

//! Handle CUDA API calls. The memory modules manage allocation state.

use crate::driver::{self};
use crate::error::{Error, Result};
use crate::memory::multicast::{self, BindInput};
use crate::memory::vmm::Allocation;
use crate::memory::{self, Memblock, VirtualAllocationHandle};
use crate::memory::{ipc, sharing, vmm};
use crate::runtime;
use cudarc::driver::sys::CUresult::*;
use cudarc::driver::sys::*;
use cuinterpose_protocol::BindingVersion;
use runtime::active;
use std::ffi::{c_int, c_void};
use std::os::fd::IntoRawFd;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, Ordering};

pub use crate::memory::context::{
    cuCtxDestroy, cuCtxDestroy_v2, cuDevicePrimaryCtxRelease, cuDevicePrimaryCtxRelease_v2,
    cuDevicePrimaryCtxReset, cuDevicePrimaryCtxReset_v2,
};
pub use crate::memory::ipc::{cuCtxDisablePeerAccess, cuCtxEnablePeerAccess};

const DEFAULT_CARRIER_MIN_BYTES: usize = 2 * 1024 * 1024;
const _: () = assert!(CUdevice_attribute::CU_DEVICE_ATTRIBUTE_DMA_BUF_SUPPORTED as u32 == 124);

static HAS_CUDA_GRAPHS: AtomicBool = AtomicBool::new(false);

fn parse_bool_flag(raw: Option<&str>) -> bool {
    let Some(flag) = raw.map(str::trim) else {
        return false;
    };
    flag == "1"
        || flag.eq_ignore_ascii_case("true")
        || flag.eq_ignore_ascii_case("yes")
        || flag.eq_ignore_ascii_case("on")
}

fn disable_dmabuf_enabled() -> bool {
    static CONFIG: OnceLock<bool> = OnceLock::new();
    *CONFIG.get_or_init(|| {
        let raw = std::env::var("CUINTERPOSE_DISABLE_DMABUF").ok();
        parse_bool_flag(raw.as_deref())
    })
}

pub fn notify_cuda_graph_instantiated() {
    HAS_CUDA_GRAPHS.store(true, Ordering::Release);
}

pub fn has_cuda_graphs() -> bool {
    HAS_CUDA_GRAPHS.load(Ordering::Acquire)
}

#[cfg(test)]
pub(crate) static CUDA_GRAPHS_TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

#[cfg(test)]
pub(crate) fn set_has_cuda_graphs_for_test(val: bool) {
    HAS_CUDA_GRAPHS.store(val, Ordering::Release);
}

fn should_promote_carrier_with(
    min_bytes: Option<usize>,
    has_cuda_graphs: bool,
    size: usize,
) -> bool {
    !has_cuda_graphs && min_bytes.is_some_and(|min| size >= min)
}

fn should_promote_carrier(size: usize) -> bool {
    should_promote_carrier_with(carriers_for_all_min_bytes(), has_cuda_graphs(), size)
}

fn parse_carriers_for_all_min_bytes(
    enabled: Option<&str>,
    min_bytes: Option<&str>,
) -> Option<usize> {
    if !parse_bool_flag(enabled) {
        return None;
    }
    let threshold = min_bytes
        .and_then(|raw| raw.trim().parse::<usize>().ok())
        .unwrap_or(DEFAULT_CARRIER_MIN_BYTES);
    Some(threshold)
}

fn carriers_for_all_min_bytes() -> Option<usize> {
    static CONFIG: OnceLock<Option<usize>> = OnceLock::new();
    *CONFIG.get_or_init(|| {
        let enabled = std::env::var("CUINTERPOSE_CARRIERS_FOR_ALL").ok();
        let min_bytes = std::env::var("CUINTERPOSE_CARRIER_MIN_BYTES").ok();
        parse_carriers_for_all_min_bytes(enabled.as_deref(), min_bytes.as_deref())
    })
}

pub fn cuDeviceGetAttribute(
    out: *mut c_int,
    attribute: CUdevice_attribute,
    device: CUdevice,
) -> Result<()> {
    if out.is_null() {
        return Err(Error::from(CUDA_ERROR_INVALID_VALUE));
    }
    unsafe { driver::cuDeviceGetAttribute(out, attribute, device) }?;
    if disable_dmabuf_enabled()
        && attribute == CUdevice_attribute::CU_DEVICE_ATTRIBUTE_DMA_BUF_SUPPORTED
    {
        unsafe { out.write(0) };
    }
    Ok(())
}

pub fn cuMemCreate(
    out: *mut u64,
    size: usize,
    prop: *const CUmemAllocationProp,
    flags: u64,
) -> Result<()> {
    if out.is_null() || prop.is_null() {
        return Err(Error::from(CUDA_ERROR_INVALID_VALUE));
    }
    let properties = unsafe { *prop };
    let tracked = vmm::tracked(&properties)?;
    let mut state = active()?;
    let reference = if tracked {
        Some(state.new_reference()?)
    } else {
        None
    };
    let context = if tracked { driver::context()? } else { 0 };
    let home_device = if tracked {
        vmm::home_device(&properties, context)?
    } else {
        None
    };
    let mut driver = 0;
    let create = crate::driver::symbols::cuMemCreate()?;
    crate::driver::result(unsafe { create(&mut driver, size, &properties, flags) })?;
    let driver = runtime::must_complete(VirtualAllocationHandle::from_driver(driver));
    let promote_carrier = properties.location.type_
        == CUmemLocationType::CU_MEM_LOCATION_TYPE_DEVICE
        && should_promote_carrier(size);
    let handle = match reference {
        Some(reference) => runtime::must_complete(state.adopt_unicast(Allocation {
            reference,
            refcounts: Default::default(),
            driver: Some(driver),
            size,
            properties,
            shared: false,
            promoted_for_carrier: promote_carrier,
            peer_access_granted: false,
            home_device,
            context,
        })),
        None => driver,
    };
    unsafe { out.write(handle) };
    Ok(())
}

pub fn cuMemRelease(handle: u64) -> Result<()> {
    let mut state = active()?;
    if let Some(handle) = VirtualAllocationHandle::from_raw(handle) {
        state.release_virtual_handle(handle)?;
    } else {
        unsafe { crate::driver::cuMemRelease(handle) }?;
        if let Some(references) = state.foreign_handles.get_mut(&handle) {
            *references -= 1;
            if *references == 0 {
                state.foreign_handles.remove(&handle);
            }
        }
    }
    Ok(())
}

pub fn cuMemRetainAllocationHandle(out: *mut u64, address: *mut c_void) -> Result<()> {
    if out.is_null() {
        return Err(Error::from(CUDA_ERROR_INVALID_VALUE));
    }
    let mut state = active()?;
    let addr = address as u64;
    if state
        .malloc_regions
        .range(..=addr)
        .next_back()
        .is_some_and(|(&start, region)| addr - start < region.extent as u64)
    {
        return Err(Error::from(CUDA_ERROR_INVALID_VALUE));
    }
    let mapping = state
        .mappings
        .range(..=addr)
        .next_back()
        .filter(|(_, mapping)| addr - mapping.address < mapping.size as u64)
        .map(|(_, mapping)| (mapping.id, mapping.handle));
    let mut driver = 0;
    unsafe { crate::driver::cuMemRetainAllocationHandle(&mut driver, address) }?;
    if let Some((id, handle)) = mapping {
        unsafe {
            out.write(runtime::must_complete(
                state.retain_backing(id, handle, driver),
            ))
        };
    } else {
        let driver = runtime::must_complete(VirtualAllocationHandle::from_driver(driver));
        let foreign = state
            .foreign_mappings
            .range(..=address as u64)
            .next_back()
            .is_some_and(|(start, size)| address as u64 - start < *size as u64);
        if foreign {
            *state.foreign_handles.entry(driver).or_default() += 1;
        }
        unsafe {
            out.write(driver);
        }
    }
    Ok(())
}

pub fn cuMemMap(address: u64, size: usize, offset: usize, handle: u64, flags: u64) -> Result<()> {
    let mut state = active()?;
    let Some(id) = state.resolve_virtual_handle(handle)? else {
        unsafe { crate::driver::cuMemMap(address, size, offset, handle, flags) }?;
        if state.foreign_handles.contains_key(&handle) {
            state.foreign_mappings.insert(address, size);
        }
        return Ok(());
    };
    if state
        .memblocks
        .get(&id)
        .and_then(Memblock::multicast)
        .is_some()
    {
        return multicast::map(
            state,
            id,
            VirtualAllocationHandle::from_raw(handle).unwrap(),
            address,
            size,
            offset,
            flags,
        );
    }
    state.map_unicast(
        id,
        VirtualAllocationHandle::from_raw(handle).unwrap(),
        address,
        size,
        offset,
        flags,
    )
}

pub fn cuMemUnmap(address: u64, size: usize) -> Result<()> {
    let mut state = active()?;
    unsafe { crate::driver::cuMemUnmap(address, size) }?;
    // CUDA unmaps only whole mappings. A successful range can include several mappings.
    state
        .foreign_mappings
        .retain(|start, _| start.wrapping_sub(address) >= size as u64);
    let addresses: Vec<_> = state
        .mappings_in_range(address, size)
        .map(|mapping| mapping.address)
        .collect();
    for start in addresses {
        let id = state.remove_mapping(start);
        runtime::must_complete(state.release_unused_memblock(id));
    }
    Ok(())
}

pub fn cuMemSetAccess(
    address: u64,
    size: usize,
    access: *const CUmemAccessDesc,
    count: usize,
) -> Result<()> {
    let mut state = active()?;
    if access.is_null() {
        unsafe { crate::driver::cuMemSetAccess(address, size, access, count) }?;
        return Ok(());
    }
    if count > isize::MAX as usize / size_of::<CUmemAccessDesc>() {
        return Err(Error::from(CUDA_ERROR_INVALID_VALUE));
    }
    let descriptors = unsafe { std::slice::from_raw_parts(access, count) };
    // A fully mapped access range can span several allocations, so prepare all metadata
    // updates before the CUDA call and publish them only after it succeeds.
    let updates: Vec<_> = state
        .mappings_in_range(address, size)
        .map(|mapping| (mapping.address, mapping.merged_access(descriptors)))
        .collect();
    unsafe { crate::driver::cuMemSetAccess(address, size, access, count) }?;
    for (start, access) in updates {
        state.set_mapping_access(start, access);
    }
    Ok(())
}

pub fn cuMemExportToShareableHandle(
    out: *mut c_void,
    handle: u64,
    kind: CUmemAllocationHandleType,
    flags: u64,
) -> Result<()> {
    let mut state = active()?;
    let Some(id) = state.resolve_virtual_handle(handle)? else {
        unsafe { crate::driver::cuMemExportToShareableHandle(out, handle, kind, flags) }?;
        return Ok(());
    };
    if out.is_null()
        || kind != CUmemAllocationHandleType::CU_MEM_HANDLE_TYPE_POSIX_FILE_DESCRIPTOR
        || flags != 0
    {
        return Err(Error::from(CUDA_ERROR_INVALID_VALUE));
    }
    let namespace_pid = state.namespace_pid;
    let memblock = state
        .memblocks
        .get_mut(&id)
        .ok_or(CUDA_ERROR_INVALID_HANDLE)?;
    if let Memblock::Unicast(allocation) = memblock
        && allocation.properties.requestedHandleTypes.0 & kind.0 == 0
    {
        return Err(Error::from(CUDA_ERROR_INVALID_VALUE));
    }
    // The ticket identifies an allocation without retaining its backing, so it cannot
    // extend the allocation's lifetime as a CUDA export FD would.
    let fd = sharing::create(memblock.reference()).map_err(|error| {
        Error::io(
            "create shareable handle ticket",
            std::io::Error::other(error),
        )
    })?;
    memblock.export(namespace_pid)?;
    unsafe { out.cast::<i32>().write(fd.into_raw_fd()) };
    Ok(())
}

pub fn cuMemImportFromShareableHandle(
    out: *mut u64,
    fd: *mut c_void,
    kind: CUmemAllocationHandleType,
) -> Result<()> {
    if out.is_null() {
        return Err(Error::from(CUDA_ERROR_INVALID_VALUE));
    }
    if kind != CUmemAllocationHandleType::CU_MEM_HANDLE_TYPE_POSIX_FILE_DESCRIPTOR {
        return Err(CUDA_ERROR_NOT_SUPPORTED.into());
    }
    let Some(reference) =
        sharing::decode(fd as isize as i32).map_err(|_| CUDA_ERROR_INVALID_HANDLE)?
    else {
        let mut state = active()?;
        let mut driver = 0;
        unsafe { crate::driver::cuMemImportFromShareableHandle(&mut driver, fd, kind) }?;
        let driver = runtime::must_complete(VirtualAllocationHandle::from_driver(driver));
        *state.foreign_handles.entry(driver).or_default() += 1;
        unsafe { out.write(driver) };
        return Ok(());
    };
    let state = active()?;
    let (_state, handle) = sharing::import_reference(state, reference)?;
    unsafe { out.write(handle) };
    Ok(())
}

pub fn cuMemGetAllocationPropertiesFromHandle(
    out: *mut CUmemAllocationProp,
    handle: u64,
) -> Result<()> {
    let state = active()?;
    let driver = match VirtualAllocationHandle::from_raw(handle) {
        Some(handle) => handle.driver_handle(&state)?,
        None => handle,
    };
    unsafe { crate::driver::cuMemGetAllocationPropertiesFromHandle(out, driver) }?;
    if let Some(allocation) = state
        .resolve_virtual_handle(handle)?
        .and_then(|id| state.memblocks.get(&id).and_then(Memblock::unicast))
    {
        // Report the recorded handle types and location. They hide the internal POSIX
        // capability of private allocations and stay the same when reconstruction makes
        // an importer create the backing, while the other flags come from the driver.
        unsafe {
            (*out).requestedHandleTypes = allocation.properties.requestedHandleTypes;
            (*out).location = allocation.properties.location;
        }
    }
    Ok(())
}

pub fn cuMulticastCreate(out: *mut u64, properties: *const CUmulticastObjectProp) -> Result<()> {
    if out.is_null() || properties.is_null() {
        return Err(Error::from(CUDA_ERROR_INVALID_VALUE));
    }
    let properties = unsafe { *properties };
    if properties.handleTypes
        != u64::from(CUmemAllocationHandleType::CU_MEM_HANDLE_TYPE_POSIX_FILE_DESCRIPTOR.0)
    {
        return Err(CUDA_ERROR_NOT_SUPPORTED.into());
    }
    let state = runtime::active()?;
    let id = memory::random()?;
    let context = driver::context()?;
    let (mut state, driver) = multicast::create_backing(state, &properties)?;
    let driver = runtime::must_complete(VirtualAllocationHandle::from_driver(driver));
    let handle = runtime::must_complete(state.adopt_multicast(id, driver, properties, context));
    unsafe { out.write(handle) };
    Ok(())
}

pub fn cuMulticastAddDevice(handle: u64, device: i32) -> Result<()> {
    let state = runtime::active()?;
    let id = state
        .resolve_virtual_handle(handle)?
        .ok_or(CUDA_ERROR_NOT_SUPPORTED)?;
    multicast::add_device(state, id, device)
}

pub fn cuMulticastBindMem(
    handle: u64,
    offset: usize,
    member: u64,
    member_offset: usize,
    size: usize,
    flags: u64,
) -> Result<()> {
    multicast::bind(
        handle,
        offset,
        size,
        flags,
        0,
        BindingVersion::V1,
        BindInput::Memory {
            handle: member,
            offset: member_offset,
        },
    )
}

pub fn cuMulticastBindMem_v2(
    handle: u64,
    device: i32,
    offset: usize,
    member: u64,
    member_offset: usize,
    size: usize,
    flags: u64,
) -> Result<()> {
    multicast::bind(
        handle,
        offset,
        size,
        flags,
        device,
        BindingVersion::V2,
        BindInput::Memory {
            handle: member,
            offset: member_offset,
        },
    )
}

pub fn cuMulticastBindAddr(
    handle: u64,
    offset: usize,
    address: u64,
    size: usize,
    flags: u64,
) -> Result<()> {
    multicast::bind(
        handle,
        offset,
        size,
        flags,
        0,
        BindingVersion::V1,
        BindInput::Address(address),
    )
}

pub fn cuMulticastBindAddr_v2(
    handle: u64,
    device: i32,
    offset: usize,
    address: u64,
    size: usize,
    flags: u64,
) -> Result<()> {
    multicast::bind(
        handle,
        offset,
        size,
        flags,
        device,
        BindingVersion::V2,
        BindInput::Address(address),
    )
}

pub fn cuMulticastUnbind(handle: u64, device: i32, offset: usize, size: usize) -> Result<()> {
    let state = runtime::active()?;
    let id = state
        .resolve_virtual_handle(handle)?
        .ok_or(CUDA_ERROR_NOT_SUPPORTED)?;
    multicast::unbind(state, id, device, offset, size)
}

pub use cuIpcOpenMemHandle as cuIpcOpenMemHandle_v2;

pub fn cuMemAlloc_v2(out: *mut CUdeviceptr, size: usize) -> Result<()> {
    if out.is_null() || size == 0 {
        return Err(CUDA_ERROR_INVALID_VALUE.into());
    }
    let mut state = runtime::active()?;
    let mut device = 0;
    unsafe { driver::cuCtxGetDevice(&mut device) }?;
    let (properties, extent) = state.allocation_layout(device, size)?;
    let reference = state.new_reference()?;
    let context = driver::context()?;
    let mut backing = 0;
    let flags = 0;
    unsafe { driver::cuMemCreate(&mut backing, extent, &properties, flags) }?;
    let backing = runtime::must_complete(VirtualAllocationHandle::from_driver(backing));
    let promote_carrier = should_promote_carrier(extent);
    let handle = runtime::must_complete(state.adopt_unicast(Allocation {
        reference,
        refcounts: Default::default(),
        driver: Some(backing),
        size: extent,
        properties,
        shared: false,
        promoted_for_carrier: promote_carrier,
        peer_access_granted: false,
        home_device: Some(device),
        context,
    }));
    let opens = 0;
    let address = state.map_malloc(handle, size, extent, opens, context, device)?;
    unsafe { out.write(address) };
    Ok(())
}

pub fn cuIpcGetMemHandle(out: *mut CUipcMemHandle, address: CUdeviceptr) -> Result<()> {
    if out.is_null() {
        return Err(Error::Cuda(CUresult::CUDA_ERROR_INVALID_VALUE));
    }
    let mut state = runtime::active()?;
    let mapping = state
        .malloc_regions
        .get(&address)
        .ok_or(CUresult::CUDA_ERROR_INVALID_VALUE)?
        .clone();
    let id = mapping.virtual_allocation_handle.id(&state)?;
    let reference = state
        .memblocks
        .get(&id)
        .ok_or(CUDA_ERROR_INVALID_HANDLE)?
        .reference();
    let ipc_handle = mapping.export_handle(reference)?;
    let namespace_pid = state.namespace_pid;
    state
        .memblocks
        .get_mut(&id)
        .ok_or(CUresult::CUDA_ERROR_INVALID_HANDLE)?
        .export(namespace_pid)?;
    unsafe { out.write(ipc_handle) };
    Ok(())
}

pub fn cuIpcOpenMemHandle(out: *mut CUdeviceptr, handle: CUipcMemHandle, flags: u32) -> Result<()> {
    if out.is_null() || flags != CUipcMem_flags::CU_IPC_MEM_LAZY_ENABLE_PEER_ACCESS as u32 {
        return Err(Error::Cuda(CUresult::CUDA_ERROR_INVALID_VALUE));
    }
    let (reference, requested, extent) = ipc::decode(handle)?;
    let mut state = runtime::active()?;
    let address = if let Some(address) = state.reopen_malloc(reference, requested, extent)? {
        address
    } else {
        let context = driver::context()?;
        let mut device = 0;
        unsafe { driver::cuCtxGetDevice(&mut device) }?;
        let (mut state, handle) = sharing::import_reference(state, reference)?;
        let opens = 1;
        state.map_malloc(handle, requested, extent, opens, context, device)?
    };
    unsafe { out.write(address) };
    Ok(())
}

pub fn cuMemFree_v2(address: CUdeviceptr) -> Result<()> {
    ipc::release(address, ipc::Ownership::Owned)
}

pub fn cuIpcCloseMemHandle(address: CUdeviceptr) -> Result<()> {
    ipc::release(address, ipc::Ownership::Imported)
}

pub fn cuMemGetAddressRange_v2(
    base: *mut CUdeviceptr,
    size: *mut usize,
    address: CUdeviceptr,
) -> Result<()> {
    let state = runtime::active()?;
    if let Some((&start, mapping)) = state.malloc_regions.range(..=address).next_back()
        && address - start < mapping.extent as u64
    {
        if address - start >= mapping.requested as u64 {
            return Err(Error::from(CUDA_ERROR_NOT_FOUND));
        }
        unsafe {
            if !base.is_null() {
                base.write(start);
            }
            if !size.is_null() {
                size.write(mapping.requested);
            }
        }
        return Ok(());
    }
    runtime::call_unlocked(state, || unsafe {
        driver::cuMemGetAddressRange_v2(base, size, address)
    })
    .map(|_| ())
}

pub fn cuPointerGetAttribute(
    data: *mut c_void,
    attribute: CUpointer_attribute,
    ptr: CUdeviceptr,
) -> Result<()> {
    if data.is_null() {
        return Err(Error::from(CUDA_ERROR_INVALID_VALUE));
    }
    let state = runtime::active()?;
    if let Some((&start, region)) = state.malloc_regions.range(..=ptr).next_back()
        && ptr - start < region.extent as u64
    {
        if ptr - start >= region.requested as u64 {
            return Err(Error::from(CUDA_ERROR_INVALID_VALUE));
        }
        match attribute {
            CUpointer_attribute::CU_POINTER_ATTRIBUTE_RANGE_START_ADDR => {
                unsafe { data.cast::<CUdeviceptr>().write(start) };
                return Ok(());
            }
            CUpointer_attribute::CU_POINTER_ATTRIBUTE_RANGE_SIZE => {
                unsafe { data.cast::<usize>().write(region.requested) };
                return Ok(());
            }
            CUpointer_attribute::CU_POINTER_ATTRIBUTE_MEMORY_TYPE => {
                unsafe {
                    data.cast::<CUmemorytype>()
                        .write(CUmemorytype::CU_MEMORYTYPE_DEVICE);
                }
                return Ok(());
            }
            CUpointer_attribute::CU_POINTER_ATTRIBUTE_CONTEXT if region.context != 0 => {
                unsafe { data.cast::<CUcontext>().write(region.context as CUcontext) };
                return Ok(());
            }
            CUpointer_attribute::CU_POINTER_ATTRIBUTE_ALLOWED_HANDLE_TYPES => {
                unsafe { data.cast::<u64>().write(0) };
                return Ok(());
            }
            CUpointer_attribute::CU_POINTER_ATTRIBUTE_IS_LEGACY_CUDA_IPC_CAPABLE => {
                unsafe { data.cast::<u32>().write(u32::from(region.opens == 0)) };
                return Ok(());
            }
            CUpointer_attribute::CU_POINTER_ATTRIBUTE_DEVICE_POINTER => {
                unsafe { data.cast::<CUdeviceptr>().write(ptr) };
                return Ok(());
            }
            _ => {}
        }
    }
    runtime::call_unlocked(state, || unsafe {
        driver::cuPointerGetAttribute(data, attribute, ptr)
    })
    .map(|_| ())
}

#[cfg(test)]
mod tests {
    use super::{
        CUDA_GRAPHS_TEST_LOCK, DEFAULT_CARRIER_MIN_BYTES, HAS_CUDA_GRAPHS, cuDeviceGetAttribute,
        cuMemGetAddressRange_v2, cuMemRetainAllocationHandle, cuPointerGetAttribute,
        notify_cuda_graph_instantiated, parse_bool_flag, parse_carriers_for_all_min_bytes,
        should_promote_carrier_with,
    };
    use crate::error::Error;
    use crate::memory::{ProcessState, VirtualAllocationHandle, ipc::MallocRegion};
    use crate::runtime;
    use cudarc::driver::sys::CUresult::{CUDA_ERROR_INVALID_VALUE, CUDA_ERROR_NOT_FOUND};
    use cudarc::driver::sys::{CUcontext, CUdevice_attribute, CUmemorytype, CUpointer_attribute};
    use std::ffi::c_void;
    use std::sync::atomic::Ordering;

    #[test]
    fn dmabuf_flag_and_cuda_graph_guard_disable_carrier_promotion() {
        assert!(!parse_bool_flag(None));
        assert!(!parse_bool_flag(Some("")));
        assert!(!parse_bool_flag(Some("0")));
        assert!(!parse_bool_flag(Some("false")));
        assert!(parse_bool_flag(Some("1")));
        assert!(parse_bool_flag(Some(" true ")));
        assert!(parse_bool_flag(Some("YES")));
        assert!(parse_bool_flag(Some("on")));

        assert!(should_promote_carrier_with(Some(4096), false, 4096));
        assert!(!should_promote_carrier_with(Some(4096), false, 2048));
        assert!(!should_promote_carrier_with(Some(4096), true, 4096));
        assert!(!should_promote_carrier_with(None, false, 4096));

        {
            let _guard = CUDA_GRAPHS_TEST_LOCK
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            notify_cuda_graph_instantiated();
            assert!(HAS_CUDA_GRAPHS.load(Ordering::Acquire));
            HAS_CUDA_GRAPHS.store(false, Ordering::Release);
        }

        let err = cuDeviceGetAttribute(
            std::ptr::null_mut(),
            CUdevice_attribute::CU_DEVICE_ATTRIBUTE_DMA_BUF_SUPPORTED,
            0,
        )
        .unwrap_err();
        assert!(matches!(err, Error::Cuda(CUDA_ERROR_INVALID_VALUE)));
    }

    #[test]
    fn carriers_for_all_parser_honors_enable_and_threshold() {
        assert_eq!(parse_carriers_for_all_min_bytes(None, None), None);
        assert_eq!(parse_carriers_for_all_min_bytes(Some("0"), None), None);
        assert_eq!(parse_carriers_for_all_min_bytes(Some("false"), None), None);
        assert_eq!(
            parse_carriers_for_all_min_bytes(Some("1"), None),
            Some(DEFAULT_CARRIER_MIN_BYTES)
        );
        assert_eq!(
            parse_carriers_for_all_min_bytes(Some(" true "), None),
            Some(DEFAULT_CARRIER_MIN_BYTES)
        );
        assert_eq!(
            parse_carriers_for_all_min_bytes(Some("YES"), Some("0")),
            Some(0)
        );
        assert_eq!(
            parse_carriers_for_all_min_bytes(Some("on"), Some("67108864")),
            Some(67_108_864)
        );
        assert_eq!(
            parse_carriers_for_all_min_bytes(Some("1"), Some("invalid")),
            Some(DEFAULT_CARRIER_MIN_BYTES)
        );
    }

    #[test]
    fn malloc_regions_preserve_cumemalloc_vmm_semantics() {
        const CHILD: &str = "CUINTERPOSE_MALLOC_SEMANTICS_TEST";
        if std::env::var_os(CHILD).is_none() {
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "handlers::tests::malloc_regions_preserve_cumemalloc_vmm_semantics",
                ])
                .env(CHILD, "1")
                .output()
                .unwrap();
            assert!(output.status.success(), "{output:?}");
            return;
        }

        let mut state = ProcessState::new(unsafe { libc::getpid() } as u32);
        let owned_handle =
            VirtualAllocationHandle::from_raw(VirtualAllocationHandle::TAG | 1).unwrap();
        let imported_handle =
            VirtualAllocationHandle::from_raw(VirtualAllocationHandle::TAG | 2).unwrap();
        let owned_base = 0x1000_0000u64;
        let owned_requested = 4097usize;
        let owned_extent = 2 * 1024 * 1024usize;
        let owned_ctx = 0xdead_beefusize;
        state.malloc_regions.insert(
            owned_base,
            MallocRegion::for_test(owned_handle, owned_requested, owned_extent, owned_ctx, 0),
        );
        let imported_base = 0x2000_0000u64;
        state.malloc_regions.insert(
            imported_base,
            MallocRegion::for_test(imported_handle, 8192, owned_extent, owned_ctx, 1),
        );
        runtime::install_for_test(state);

        // cuMemRetainAllocationHandle must reject cuMemAlloc-originated and IPC-opened
        // regions across both requested bytes and VMM granularity padding.
        for addr in [
            owned_base,
            owned_base + owned_requested as u64 - 1,
            owned_base + owned_requested as u64,
            imported_base,
        ] {
            let mut out = 77u64;
            let err = cuMemRetainAllocationHandle(&mut out, addr as *mut c_void).unwrap_err();
            assert!(
                matches!(err, Error::Cuda(CUDA_ERROR_INVALID_VALUE)),
                "addr {addr:#x}: unexpected {err:?}"
            );
            assert_eq!(out, 77);
        }

        // cuMemGetAddressRange_v2 reports exact requested bounds and rejects VMM padding.
        let (mut base, mut size) = (0u64, 0usize);
        cuMemGetAddressRange_v2(&mut base, &mut size, owned_base + 4096).unwrap();
        assert_eq!((base, size), (owned_base, owned_requested));
        assert!(matches!(
            cuMemGetAddressRange_v2(&mut base, &mut size, owned_base + owned_requested as u64),
            Err(Error::Cuda(CUDA_ERROR_NOT_FOUND))
        ));

        // cuPointerGetAttribute reports native cuMemAlloc semantics on owned regions.
        let interior = owned_base + 128;
        let mut range_start = 0u64;
        cuPointerGetAttribute(
            (&raw mut range_start).cast(),
            CUpointer_attribute::CU_POINTER_ATTRIBUTE_RANGE_START_ADDR,
            interior,
        )
        .unwrap();
        assert_eq!(range_start, owned_base);

        let mut range_size = 0usize;
        cuPointerGetAttribute(
            (&raw mut range_size).cast(),
            CUpointer_attribute::CU_POINTER_ATTRIBUTE_RANGE_SIZE,
            interior,
        )
        .unwrap();
        assert_eq!(range_size, owned_requested);

        let mut memory_type = CUmemorytype::CU_MEMORYTYPE_HOST;
        cuPointerGetAttribute(
            (&raw mut memory_type).cast(),
            CUpointer_attribute::CU_POINTER_ATTRIBUTE_MEMORY_TYPE,
            interior,
        )
        .unwrap();
        assert_eq!(memory_type, CUmemorytype::CU_MEMORYTYPE_DEVICE);

        let mut context: CUcontext = std::ptr::null_mut();
        cuPointerGetAttribute(
            (&raw mut context).cast(),
            CUpointer_attribute::CU_POINTER_ATTRIBUTE_CONTEXT,
            interior,
        )
        .unwrap();
        assert_eq!(context as usize, owned_ctx);

        let mut allowed_handle_types = u64::MAX;
        cuPointerGetAttribute(
            (&raw mut allowed_handle_types).cast(),
            CUpointer_attribute::CU_POINTER_ATTRIBUTE_ALLOWED_HANDLE_TYPES,
            interior,
        )
        .unwrap();
        assert_eq!(allowed_handle_types, 0);

        let mut ipc_capable = 0u32;
        cuPointerGetAttribute(
            (&raw mut ipc_capable).cast(),
            CUpointer_attribute::CU_POINTER_ATTRIBUTE_IS_LEGACY_CUDA_IPC_CAPABLE,
            interior,
        )
        .unwrap();
        assert_eq!(ipc_capable, 1);

        let mut dev_ptr = 0u64;
        cuPointerGetAttribute(
            (&raw mut dev_ptr).cast(),
            CUpointer_attribute::CU_POINTER_ATTRIBUTE_DEVICE_POINTER,
            interior,
        )
        .unwrap();
        assert_eq!(dev_ptr, interior);

        // Imported IPC regions report IS_LEGACY_CUDA_IPC_CAPABLE == 0.
        let mut imported_ipc_capable = 1u32;
        cuPointerGetAttribute(
            (&raw mut imported_ipc_capable).cast(),
            CUpointer_attribute::CU_POINTER_ATTRIBUTE_IS_LEGACY_CUDA_IPC_CAPABLE,
            imported_base,
        )
        .unwrap();
        assert_eq!(imported_ipc_capable, 0);

        // Null output data and VMM tail padding are rejected with INVALID_VALUE.
        assert!(matches!(
            cuPointerGetAttribute(
                std::ptr::null_mut(),
                CUpointer_attribute::CU_POINTER_ATTRIBUTE_RANGE_SIZE,
                interior,
            ),
            Err(Error::Cuda(CUDA_ERROR_INVALID_VALUE))
        ));
        assert!(matches!(
            cuPointerGetAttribute(
                (&raw mut range_size).cast(),
                CUpointer_attribute::CU_POINTER_ATTRIBUTE_RANGE_SIZE,
                owned_base + owned_requested as u64,
            ),
            Err(Error::Cuda(CUDA_ERROR_INVALID_VALUE))
        ));
    }
}
