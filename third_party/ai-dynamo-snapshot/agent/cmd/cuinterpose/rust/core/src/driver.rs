// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES.
// Modifications Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

//! The frontend resolves these typed CUDA entry points, whose signatures follow NVIDIA
//! cuda.h and cudaTypedefs.h. cudarc supplies only types and constants. Calls preserve
//! driver-written outputs even on failure, and missing optional symbols fail when used.

use crate::error::{Error, Result};
use cudarc::driver::sys::CUresult::{
    CUDA_ERROR_INVALID_HANDLE, CUDA_ERROR_NOT_INITIALIZED, CUDA_SUCCESS,
};
use cudarc::driver::sys::{
    CUcontext, CUdevice, CUdevice_attribute, CUdeviceptr, CUmemAccess_flags, CUmemAccessDesc,
    CUmemAllocationGranularity_flags, CUmemAllocationHandleType, CUmemAllocationProp,
    CUmemAllocationType, CUmemGenericAllocationHandle, CUmemLocation, CUmemLocationType,
    CUmulticastObjectProp, CUpointer_attribute, CUresult, CUstream_flags,
};
use std::ffi::{c_char, c_void};
use std::os::fd::{AsFd, AsRawFd, BorrowedFd, FromRawFd, OwnedFd};

pub fn import_posix(fd: BorrowedFd<'_>) -> Result<CUmemGenericAllocationHandle> {
    let mut handle = 0;
    unsafe {
        cuMemImportFromShareableHandle(
            &mut handle,
            fd.as_raw_fd() as usize as *mut c_void,
            CUmemAllocationHandleType::CU_MEM_HANDLE_TYPE_POSIX_FILE_DESCRIPTOR,
        )
    }?;
    Ok(handle)
}

pub fn export_posix(handle: CUmemGenericAllocationHandle) -> Result<OwnedFd> {
    let mut fd = -1;
    unsafe {
        cuMemExportToShareableHandle(
            (&mut fd as *mut i32).cast(),
            handle,
            CUmemAllocationHandleType::CU_MEM_HANDLE_TYPE_POSIX_FILE_DESCRIPTOR,
            0,
        )
    }?;
    if fd < 0 {
        return Err(Error::from(CUDA_ERROR_INVALID_HANDLE));
    }
    // CUDA transfers ownership of a fresh descriptor on successful POSIX export.
    let fd = unsafe { OwnedFd::from_raw_fd(fd) };
    rustix::io::fcntl_setfd(&fd, rustix::io::FdFlags::CLOEXEC)
        .map_err(|error| Error::io("mark CUDA export close-on-exec", error))?;
    Ok(fd)
}
pub fn result(code: CUresult) -> Result<()> {
    if code == CUDA_SUCCESS {
        Ok(())
    } else {
        Err(Error::Cuda(code))
    }
}

macro_rules! functions {
    (required { $($required:ident($($rarg:ident: $rty:ty),*);)* }
     optional { $($optional:ident($($oarg:ident: $oty:ty),*);)* }) => {
        functions!(@define $($required($($rarg: $rty),*);)* $($optional($($oarg: $oty),*);)*);

        pub(crate) fn initialize() -> Result<()> {
            let symbols = Symbols::resolve();
            $(if symbols.$required.is_none() {
                return Err(Error::Startup(concat!("missing required CUDA symbol ", stringify!($required))));
            })*
            let _ = SYMBOLS.set(symbols);
            Ok(())
        }
    };
    (@define $($name:ident($($arg:ident: $ty:ty),*);)*) => {
        struct Symbols {
            $($name: Option<unsafe extern "C" fn($($ty),*) -> CUresult>,)*
        }
        static SYMBOLS: std::sync::OnceLock<Symbols> = std::sync::OnceLock::new();

        impl Symbols {
            fn resolve() -> Self {
                // Symbol resolution can enter the dynamic loader, so it must happen
                // outside the state mutex and OnceLock initialization. Concurrent
                // attempts can resolve independently and publish equivalent tables
                // without waiting.
                Self {
                    $($name: {
                        let address = crate::driver(
                            std::ffi::CStr::from_bytes_with_nul(
                                concat!(stringify!($name), "\0").as_bytes()).expect("static CUDA symbol"));
                        if address.is_null() {
                            None
                        } else {
                            // The frontend resolves this exact NVIDIA driver signature.
                            Some(unsafe { std::mem::transmute::<*mut c_void,
                                unsafe extern "C" fn($($ty),*) -> CUresult>(address) })
                        }
                    },)*
                }
            }
        }

        pub mod symbols {
            use super::*;
            $(
                pub fn $name() -> Result<unsafe extern "C" fn($($ty),*) -> CUresult> {
                    SYMBOLS.get().and_then(|symbols| symbols.$name)
                        .ok_or(Error::from(CUDA_ERROR_NOT_INITIALIZED))
                }
            )*
        }
        $(
        pub unsafe fn $name($($arg: $ty),*) -> Result<()> {
            let function = symbols::$name()?;
            result(unsafe { function($($arg),*) })
        }
    )*};
}

// Startup requires VMM, context, and host copy functions. Multicast functions are
// optional so drivers without them can run unicast workloads.
functions! {
    required {
        cuCtxEnablePeerAccess(peer: CUcontext, flags: u32);
        cuCtxDisablePeerAccess(peer: CUcontext);
        cuDeviceGetAttribute(value: *mut i32, attribute: CUdevice_attribute, device: CUdevice);
        cuCtxDestroy(context: CUcontext);
        cuCtxDestroy_v2(context: CUcontext);
        cuCtxSynchronize();
        cuMemFree_v2(address: CUdeviceptr);
        cuMemGetAddressRange_v2(base: *mut CUdeviceptr, size: *mut usize, address: CUdeviceptr);
        cuPointerGetAttribute(data: *mut c_void, attribute: CUpointer_attribute, ptr: CUdeviceptr);
        cuCtxGetCurrent(context: *mut *mut c_void);
        cuCtxGetDevice(device: *mut CUdevice);
        cuCtxSetCurrent(context: *mut c_void);
        cuDevicePrimaryCtxRelease(device: CUdevice);
        cuDevicePrimaryCtxRelease_v2(device: CUdevice);
        cuDevicePrimaryCtxReset(device: CUdevice);
        cuDevicePrimaryCtxReset_v2(device: CUdevice);
        cuDevicePrimaryCtxGetState(device: CUdevice, flags: *mut u32, active: *mut i32);
        cuDevicePrimaryCtxRetain(context: *mut *mut c_void, device: CUdevice);
        cuMemAddressFree(address: CUdeviceptr, size: usize);
        cuMemAddressReserve(address: *mut CUdeviceptr, size: usize, alignment: usize, requested: CUdeviceptr, flags: u64);
        cuMemCreate(handle: *mut CUmemGenericAllocationHandle, size: usize, properties: *const CUmemAllocationProp, flags: u64);
        cuMemGetAllocationGranularity(size: *mut usize, properties: *const CUmemAllocationProp, flags: CUmemAllocationGranularity_flags);
        cuMemExportToShareableHandle(output: *mut c_void, handle: CUmemGenericAllocationHandle, handle_type: CUmemAllocationHandleType, flags: u64);
        cuMemGetAllocationPropertiesFromHandle(properties: *mut CUmemAllocationProp, handle: CUmemGenericAllocationHandle);
        cuMemHostRegister_v2(address: *mut c_void, size: usize, flags: u32);
        cuMemHostUnregister(address: *mut c_void);
        cuMemImportFromShareableHandle(handle: *mut CUmemGenericAllocationHandle, shareable: *mut c_void, handle_type: CUmemAllocationHandleType);
        cuMemMap(address: CUdeviceptr, size: usize, offset: usize, handle: CUmemGenericAllocationHandle, flags: u64);
        cuMemRelease(handle: CUmemGenericAllocationHandle);
        cuMemRetainAllocationHandle(handle: *mut CUmemGenericAllocationHandle, address: *mut c_void);
        cuMemSetAccess(address: CUdeviceptr, size: usize, access: *const CUmemAccessDesc, count: usize);
        cuMemUnmap(address: CUdeviceptr, size: usize);
        cuMemcpyDtoHAsync_v2(host: *mut c_void, device: CUdeviceptr, size: usize, stream: *mut c_void);
        cuMemcpyHtoDAsync_v2(device: CUdeviceptr, host: *const c_void, size: usize, stream: *mut c_void);
        cuStreamCreate(stream: *mut *mut c_void, flags: CUstream_flags);
        cuStreamDestroy_v2(stream: *mut c_void);
        cuStreamSynchronize(stream: *mut c_void);
    }
    optional {
        cuDeviceGetCount(count: *mut i32);
        cuDeviceGetPCIBusId(pci_bus_id: *mut c_char, len: i32, dev: CUdevice);
        cuDeviceGetUuid_v2(uuid: *mut [u8; 16], dev: CUdevice);
        cuMulticastAddDevice(group: CUmemGenericAllocationHandle, device: CUdevice);
        cuMulticastBindAddr(group: CUmemGenericAllocationHandle, offset: usize, address: CUdeviceptr, size: usize, flags: u64);
        cuMulticastBindAddr_v2(group: CUmemGenericAllocationHandle, device: CUdevice, offset: usize, address: CUdeviceptr, size: usize, flags: u64);
        cuMulticastBindMem(group: CUmemGenericAllocationHandle, offset: usize, member: CUmemGenericAllocationHandle, member_offset: usize, size: usize, flags: u64);
        cuMulticastBindMem_v2(group: CUmemGenericAllocationHandle, device: CUdevice, offset: usize, member: CUmemGenericAllocationHandle, member_offset: usize, size: usize, flags: u64);
        cuMulticastCreate(group: *mut CUmemGenericAllocationHandle, properties: *const CUmulticastObjectProp);
        cuMulticastUnbind(group: CUmemGenericAllocationHandle, device: CUdevice, offset: usize, size: usize);
    }
}

pub(super) fn context() -> Result<usize> {
    let mut context = std::ptr::null_mut::<c_void>();
    unsafe { crate::driver::cuCtxGetCurrent(&mut context) }?;
    Ok(context as usize)
}

pub struct Context {
    previous: *mut c_void,
    primary: Option<i32>,
    changed: bool,
}

impl Context {
    /// Run in the recorded context. If `context` is zero, retain the primary context
    /// for `device` until the call completes.
    pub fn run<T>(context: usize, device: i32, body: impl FnOnce() -> Result<T>) -> Result<T> {
        let context = Self::enter(context, device)?;
        let result = body();
        let left = context.leave();
        // Cleanup runs even after an operation fails, while the operation's original
        // error takes precedence over a cleanup error.
        let value = result?;
        left?;
        Ok(value)
    }
    pub fn enter(context: usize, device: i32) -> Result<Self> {
        let mut previous = std::ptr::null_mut();
        unsafe { crate::driver::cuCtxGetCurrent(&mut previous) }?;
        let mut target = context as *mut c_void;
        let mut primary = None;
        if target.is_null() {
            unsafe { crate::driver::cuDevicePrimaryCtxRetain(&mut target, device) }?;
            primary = Some(device);
        }
        let changed = target != previous;
        if changed && let Err(error) = unsafe { crate::driver::cuCtxSetCurrent(target) } {
            if let Some(device) = primary
                && let Err(cleanup) = unsafe { crate::driver::cuDevicePrimaryCtxRelease_v2(device) }
            {
                eprintln!(
                    "cuinterpose: release primary context for device {device} after {error}: {cleanup}"
                );
            }
            return Err(error);
        }
        Ok(Self {
            previous,
            primary,
            changed,
        })
    }

    pub fn leave(self) -> Result<()> {
        if self.changed {
            unsafe { crate::driver::cuCtxSetCurrent(self.previous) }?;
        }
        if let Some(device) = self.primary {
            unsafe { crate::driver::cuDevicePrimaryCtxRelease_v2(device) }?;
        }
        Ok(())
    }
}

const RM_EXPORT_MAX_INSTANCES: u32 = 64;
const RM_EXPORT_OP_RESET: u32 = 0;
const RM_EXPORT_OP_SET_ACTIVE: u32 = 1;
const RM_EXPORT_OP_SET_MAPPING: u32 = 2;
const RM_EXPORT_OP_BEGIN_CAPTURE: u32 = 3;
const RM_EXPORT_OP_END_CAPTURE: u32 = 4;

type RmExportControlFn = unsafe extern "C" fn(u32, u32, u32) -> u32;

fn rm_export_control_fn() -> Option<RmExportControlFn> {
    static CONTROL: std::sync::OnceLock<Option<RmExportControlFn>> = std::sync::OnceLock::new();
    *CONTROL.get_or_init(|| {
        let address = crate::driver(c"__cuinterpose_rm_export_control");
        if address.is_null() {
            None
        } else {
            Some(unsafe { std::mem::transmute::<*mut c_void, RmExportControlFn>(address) })
        }
    })
}

struct ExportProbe {
    handle: CUmemGenericAllocationHandle,
    fd: OwnedFd,
    gran: usize,
}

impl ExportProbe {
    fn create(dev: i32) -> Result<Option<Self>> {
        let mut prop: CUmemAllocationProp = unsafe { std::mem::zeroed() };
        prop.type_ = CUmemAllocationType::CU_MEM_ALLOCATION_TYPE_PINNED;
        prop.requestedHandleTypes =
            CUmemAllocationHandleType::CU_MEM_HANDLE_TYPE_POSIX_FILE_DESCRIPTOR;
        prop.location = CUmemLocation {
            type_: CUmemLocationType::CU_MEM_LOCATION_TYPE_DEVICE,
            id: dev,
        };
        let mut gran = 0usize;
        if unsafe {
            cuMemGetAllocationGranularity(
                &mut gran,
                &prop,
                CUmemAllocationGranularity_flags::CU_MEM_ALLOC_GRANULARITY_MINIMUM,
            )
        }
        .is_err()
            || gran == 0
        {
            return Ok(None);
        }

        let mut handle: CUmemGenericAllocationHandle = 0;
        if unsafe { cuMemCreate(&mut handle, gran, &prop, 0) }.is_err()
            && Context::run(0, dev, || unsafe {
                cuMemCreate(&mut handle, gran, &prop, 0)
            })
            .is_err()
        {
            return Ok(None);
        }

        match export_posix(handle) {
            Ok(fd) => Ok(Some(Self { handle, fd, gran })),
            Err(_) => {
                unsafe { cuMemRelease(handle) }?;
                Ok(None)
            }
        }
    }

    fn capture_raw_instance(&self, ctrl: RmExportControlFn) -> Result<Option<u32>> {
        unsafe { ctrl(RM_EXPORT_OP_BEGIN_CAPTURE, 0, 0) };
        let imported = import_posix(self.fd.as_fd());
        let inst = unsafe { ctrl(RM_EXPORT_OP_END_CAPTURE, 0, 0) };
        if let Ok(imp_handle) = imported {
            unsafe { cuMemRelease(imp_handle) }?;
        }
        if inst < RM_EXPORT_MAX_INSTANCES {
            Ok(Some(inst))
        } else {
            Ok(None)
        }
    }

    fn verify_import_for_device(&self, dev: i32) -> Result<bool> {
        let Ok(imp_handle) = import_posix(self.fd.as_fd()) else {
            return Ok(false);
        };
        let mut props: CUmemAllocationProp = unsafe { std::mem::zeroed() };
        if unsafe { cuMemGetAllocationPropertiesFromHandle(&mut props, imp_handle) }.is_err()
            || props.location.type_ != CUmemLocationType::CU_MEM_LOCATION_TYPE_DEVICE
            || props.location.id != dev
        {
            unsafe { cuMemRelease(imp_handle) }?;
            return Ok(false);
        }
        let mut va: CUdeviceptr = 0;
        if let Err(err) = unsafe { cuMemAddressReserve(&mut va, self.gran, 0, 0, 0) } {
            unsafe { cuMemRelease(imp_handle) }?;
            return Err(err);
        }
        let map_ok = unsafe { cuMemMap(va, self.gran, 0, imp_handle, 0) }.is_ok();
        let mut access_ok = false;
        if map_ok {
            let desc = CUmemAccessDesc {
                location: CUmemLocation {
                    type_: CUmemLocationType::CU_MEM_LOCATION_TYPE_DEVICE,
                    id: dev,
                },
                flags: CUmemAccess_flags::CU_MEM_ACCESS_FLAGS_PROT_READWRITE,
            };
            access_ok = unsafe { cuMemSetAccess(va, self.gran, &desc, 1) }.is_ok()
                || Context::run(0, dev, || unsafe {
                    cuMemSetAccess(va, self.gran, &desc, 1)
                })
                .is_ok();
            unsafe { cuMemUnmap(va, self.gran) }?;
        }
        unsafe { cuMemAddressFree(va, self.gran) }?;
        unsafe { cuMemRelease(imp_handle) }?;
        Ok(map_ok && access_ok)
    }

    fn release(self) -> Result<()> {
        drop(self.fd);
        unsafe { cuMemRelease(self.handle) }
    }
}

pub(crate) fn reset_export_device_instance_map() {
    if let Some(ctrl) = rm_export_control_fn() {
        unsafe { ctrl(RM_EXPORT_OP_RESET, 0, 0) };
    }
}

pub(crate) fn capture_source_device_instances() -> Result<Vec<u32>> {
    let Some(ctrl) = rm_export_control_fn() else {
        return Ok(Vec::new());
    };
    let mut count = 0i32;
    if unsafe { cuDeviceGetCount(&mut count) }.is_err() || count <= 0 {
        return Ok(Vec::new());
    }
    unsafe { ctrl(RM_EXPORT_OP_SET_ACTIVE, 0, 0) };
    let mut instances = Vec::with_capacity(count as usize);
    for dev in 0..count {
        let Some(probe) = ExportProbe::create(dev)? else {
            return Ok(Vec::new());
        };
        let captured = probe.capture_raw_instance(ctrl);
        let released = probe.release();
        let maybe_inst = captured?;
        released?;
        let Some(inst) = maybe_inst else {
            return Ok(Vec::new());
        };
        instances.push(inst);
    }
    Ok(instances)
}

fn program_export_instance_pairs(ctrl: RmExportControlFn, pairs: &[(u32, u32)]) {
    unsafe { ctrl(RM_EXPORT_OP_RESET, 0, 0) };
    let mut any_diff = false;
    for &(dst_inst, src_inst) in pairs {
        unsafe { ctrl(RM_EXPORT_OP_SET_MAPPING, dst_inst, src_inst) };
        if dst_inst != src_inst {
            any_diff = true;
        }
    }
    if any_diff {
        unsafe { ctrl(RM_EXPORT_OP_SET_ACTIVE, 1, 0) };
    }
}

pub(crate) fn refresh_export_device_instance_map(source_instances: &[u32]) -> Result<()> {
    let Some(ctrl) = rm_export_control_fn() else {
        return Ok(());
    };
    unsafe { ctrl(RM_EXPORT_OP_RESET, 0, 0) };
    let mut count = 0i32;
    if unsafe { cuDeviceGetCount(&mut count) }.is_err() || count <= 0 {
        return Ok(());
    }

    let mut probes: Vec<ExportProbe> = Vec::with_capacity(count as usize);
    let mut dst_instances: Vec<u32> = Vec::with_capacity(count as usize);
    let mut unsupported = false;
    for dev in 0..count {
        match ExportProbe::create(dev)? {
            Some(probe) => match probe.capture_raw_instance(ctrl)? {
                Some(inst) => {
                    dst_instances.push(inst);
                    probes.push(probe);
                }
                None => {
                    probe.release()?;
                    unsupported = true;
                    break;
                }
            },
            None => {
                unsupported = true;
                break;
            }
        }
    }
    if unsupported {
        for probe in probes {
            probe.release()?;
        }
        return Ok(());
    }

    let resolve_result = (|| -> Result<Vec<(u32, u32)>> {
        if source_instances.len() == probes.len() {
            let fast_pairs: Vec<(u32, u32)> = dst_instances
                .iter()
                .copied()
                .zip(source_instances.iter().copied())
                .collect();
            program_export_instance_pairs(ctrl, &fast_pairs);
            let mut all_verified = true;
            for (idx, probe) in probes.iter().enumerate() {
                if !probe.verify_import_for_device(idx as i32)? {
                    all_verified = false;
                    break;
                }
            }
            if all_verified {
                return Ok(fast_pairs);
            }
        }

        let mut discovered: Vec<(u32, u32)> = Vec::with_capacity(probes.len());
        for (idx, (probe, &dst_inst)) in probes.iter().zip(&dst_instances).enumerate() {
            let mut matched_src: Option<u32> = None;
            for cand in 0..RM_EXPORT_MAX_INSTANCES {
                if discovered.iter().any(|&(_, used_src)| used_src == cand) {
                    continue;
                }
                let mut trial = discovered.clone();
                trial.push((dst_inst, cand));
                program_export_instance_pairs(ctrl, &trial);
                if probe.verify_import_for_device(idx as i32)? {
                    matched_src = Some(cand);
                    break;
                }
            }
            if let Some(src_inst) = matched_src {
                discovered.push((dst_inst, src_inst));
            }
        }
        Ok(discovered)
    })();

    let mut release_err: Option<Error> = None;
    for probe in probes {
        if let Err(err) = probe.release()
            && release_err.is_none()
        {
            release_err = Some(err);
        }
    }

    let final_pairs = resolve_result?;
    if let Some(err) = release_err {
        unsafe { ctrl(RM_EXPORT_OP_RESET, 0, 0) };
        return Err(err);
    }
    program_export_instance_pairs(ctrl, &final_pairs);
    Ok(())
}
