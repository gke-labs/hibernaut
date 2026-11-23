// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES.
// Modifications Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

//! Validate, inspect, and update the local checkpoint state.

use super::vmm::{Allocation, Mapping, access_metadata, location_metadata};
use super::{Memblock, ProcessState, sharing};
use crate::error::{Error, Result};
use crate::runtime;
use cudarc::driver::sys::CUresult::*;
use cudarc::driver::sys::{CUcontext, CUmemAccess_flags, CUmemAccessDesc, CUmemLocationType};
use cuinterpose_protocol::{AllocationId, Operation, Reply};
use runtime::export_cache;
use std::collections::{BTreeMap, BTreeSet};
use std::ffi::c_void;
use std::os::fd::AsFd;
use std::sync::OnceLock;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Phase {
    Active,
    Checkpointing,
    MulticastPrepared,
    AllocationsSaved,
    UnicastPrepared,
    AllocationsLoaded,
    UnicastRestored,
    MulticastCreatorsRestored,
    MulticastImportersRestored,
    MulticastDevicesRestored,
}

impl Phase {
    /// Validate local phase order before changing state and select the state to publish
    /// on success. Barriers between processes belong to the coordinator.
    pub(crate) fn next(self, operation: Operation) -> Result<Self> {
        let (expected, next) = match operation {
            Operation::PrepareMulticast => (Self::Checkpointing, Self::MulticastPrepared),
            Operation::SaveAllocations => (Self::MulticastPrepared, Self::AllocationsSaved),
            Operation::PrepareUnicast => (Self::AllocationsSaved, Self::UnicastPrepared),
            Operation::LoadAllocations => (Self::UnicastPrepared, Self::AllocationsLoaded),
            Operation::RestoreUnicast => (Self::AllocationsLoaded, Self::UnicastRestored),
            Operation::RestoreMulticastCreators => {
                (Self::UnicastRestored, Self::MulticastCreatorsRestored)
            }
            Operation::RestoreMulticastImporters => (
                Self::MulticastCreatorsRestored,
                Self::MulticastImportersRestored,
            ),
            Operation::RestoreMulticastDevices => (
                Self::MulticastImportersRestored,
                Self::MulticastDevicesRestored,
            ),
            Operation::RestoreMulticastBindings => (Self::MulticastDevicesRestored, Self::Active),
        };
        if self != expected {
            return Err(Error::OutOfOrder {
                expected,
                actual: self,
            });
        }
        Ok(next)
    }
}

impl ProcessState {
    pub fn inspect(&self) -> Result<Vec<cuinterpose_protocol::Record>> {
        use cuinterpose_protocol::Record;
        if !matches!(
            self.phase,
            Phase::Active | Phase::Checkpointing | Phase::UnicastPrepared
        ) || self.unlocked_driver_calls != 0
        {
            return Err(Error::from(CUDA_ERROR_NOT_READY));
        }
        if !self.foreign_handles.is_empty() || !self.foreign_mappings.is_empty() {
            return Err(Error::ForeignMemoryHeld {
                handles: self.foreign_handles.len(),
                mappings: self.foreign_mappings.len(),
            });
        }
        let mut records = Vec::new();
        for allocation in self.memblocks.values().filter_map(Memblock::unicast) {
            if crate::handlers::has_cuda_graphs()
                && (allocation.shared || allocation.peer_access_granted)
            {
                return Err(CUDA_ERROR_NOT_SUPPORTED.into());
            }
            let virtual_allocation_handle_count = self
                .virtual_allocation_handles
                .values()
                .filter(|entry| entry.id == allocation.reference.id)
                .map(|entry| entry.references)
                .sum();
            let record = Record::Allocation {
                allocation: allocation.reference,
                shared: allocation.shared,
                peer_access_granted: allocation.effective_peer_carrier(),
                size: allocation.size as u64,
                allocation_type: allocation.properties.type_ as u32,
                handle_types: allocation.properties.requestedHandleTypes.0,
                location: location_metadata(allocation.properties.location),
                virtual_allocation_handle_count,
            };
            records.push(record);
        }
        for mapping in self.mappings.values() {
            if self
                .memblocks
                .get(&mapping.id)
                .and_then(Memblock::multicast)
                .is_some()
            {
                continue;
            }
            let record = Record::Mapping {
                allocation: self
                    .memblocks
                    .get(&mapping.id)
                    .and_then(Memblock::unicast)
                    .ok_or(CUDA_ERROR_INVALID_HANDLE)?
                    .reference,
                address: mapping.address,
                size: mapping.size as u64,
                offset: mapping.offset as u64,
                access: access_metadata(&mapping.access),
            };
            records.push(record);
        }
        super::multicast::describe(self, &mut records)?;
        Ok(records)
    }

    /// The application has completed all CUDA work and remains paused through restore.
    /// Holding the mutex across both the state change and inspection keeps later phases
    /// consistent with the records returned to the coordinator.
    pub fn begin_checkpoint(&mut self) -> Result<Vec<cuinterpose_protocol::Record>> {
        if self.phase != Phase::Active || self.unlocked_driver_calls != 0 {
            return Err(CUDA_ERROR_NOT_READY.into());
        }
        let records = self.inspect()?;
        self.phase = Phase::Checkpointing;
        runtime::close_hook_gate();
        Ok(records)
    }

    /// Check the complete local plan before changing any state. The coordinator
    /// selects holders from the frozen group. Each participant verifies that the
    /// plan names exactly its host-carrier allocations with their original identities.
    fn select_checkpoint_owners(
        &mut self,
        owners: &[cuinterpose_protocol::AllocationOwner],
    ) -> Result<()> {
        let mut selected = BTreeMap::new();
        for owner in owners {
            let allocation = self
                .memblocks
                .get(&owner.allocation.id)
                .and_then(Memblock::unicast)
                .ok_or(CUDA_ERROR_INVALID_HANDLE)?;
            if !allocation.uses_host_carrier()
                || allocation.reference != owner.allocation
                || owner.owner_pid == 0
                || selected
                    .insert(owner.allocation.id, owner.owner_pid)
                    .is_some()
            {
                return Err(CUDA_ERROR_INVALID_VALUE.into());
            }
        }
        if selected.len()
            != self
                .memblocks
                .values()
                .filter_map(Memblock::unicast)
                .filter(|a| a.uses_host_carrier())
                .count()
        {
            return Err(CUDA_ERROR_INVALID_VALUE.into());
        }
        self.checkpoint_owners = selected;
        Ok(())
    }

    fn collect_owned_carrier_allocations(
        &mut self,
    ) -> Result<(Vec<super::host_carrier::AllocationContent>, u64)> {
        use super::host_carrier::AllocationContent;
        let ids: Vec<_> = self
            .memblocks
            .values()
            .filter_map(Memblock::unicast)
            .filter(|a| {
                a.uses_host_carrier()
                    && self.checkpoint_owners.get(&a.reference.id) == Some(&self.namespace_pid)
            })
            .map(|a| a.reference.id)
            .collect();
        let mut bytes = 0u64;
        let mut allocations = Vec::with_capacity(ids.len());
        for id in ids {
            let allocation = self
                .memblocks
                .get_mut(&id)
                .and_then(Memblock::unicast_mut)
                .ok_or(CUDA_ERROR_INVALID_HANDLE)?;
            if allocation.driver.is_none() {
                let mapping = self
                    .mappings
                    .values()
                    .find(|m| m.id == id)
                    .ok_or(CUDA_ERROR_INVALID_HANDLE)?;
                let mut driver = 0;
                unsafe {
                    crate::driver::cuMemRetainAllocationHandle(
                        &mut driver,
                        mapping.address as usize as *mut c_void,
                    )
                }?;
                allocation.driver = Some(driver);
            }
            bytes = bytes
                .checked_add(allocation.size as u64)
                .ok_or(CUDA_ERROR_OUT_OF_MEMORY)?;
            allocations.push(AllocationContent::from(&*allocation));
        }
        Ok((allocations, bytes))
    }

    fn collect_tracked_contexts_and_devices(&self) -> (BTreeMap<usize, i32>, BTreeSet<i32>) {
        let mut contexts = BTreeMap::new();
        let mut devices = BTreeSet::new();
        for memblock in self.memblocks.values() {
            match memblock {
                Memblock::Unicast(allocation) => {
                    let dev = allocation.home_device.unwrap_or_else(|| {
                        if allocation.properties.location.type_
                            == CUmemLocationType::CU_MEM_LOCATION_TYPE_DEVICE
                        {
                            allocation.properties.location.id
                        } else {
                            0
                        }
                    });
                    if allocation.context != 0 {
                        contexts.entry(allocation.context).or_insert(dev.max(0));
                    }
                    if let Some(home) = allocation.home_device
                        && home >= 0
                    {
                        devices.insert(home);
                    }
                    if allocation.properties.location.type_
                        == CUmemLocationType::CU_MEM_LOCATION_TYPE_DEVICE
                        && allocation.properties.location.id >= 0
                    {
                        devices.insert(allocation.properties.location.id);
                    }
                }
                Memblock::Multicast(object) => {
                    let dev = object
                        .devices
                        .first()
                        .copied()
                        .or_else(|| object.bindings.first().map(|b| b.device))
                        .unwrap_or(0);
                    if object.context != 0 {
                        contexts.entry(object.context).or_insert(dev.max(0));
                    }
                    for &d in &object.devices {
                        if d >= 0 {
                            devices.insert(d);
                        }
                    }
                    for binding in &object.bindings {
                        if binding.device >= 0 {
                            devices.insert(binding.device);
                        }
                    }
                }
            }
        }
        for region in self.malloc_regions.values() {
            if region.context != 0 {
                contexts.entry(region.context).or_insert(0);
            }
        }
        for (&owner_ctx, peers) in &self.malloc_peers {
            if owner_ctx != 0 {
                contexts.entry(owner_ctx).or_insert(0);
            }
            for (&peer_ctx, &peer_dev) in peers {
                if peer_ctx != 0 {
                    contexts.entry(peer_ctx).or_insert(peer_dev.max(0));
                }
                if peer_dev >= 0 {
                    devices.insert(peer_dev);
                }
            }
        }
        for (&dev, &ctx) in &self.retained_peer_primary_contexts {
            if ctx != 0 {
                contexts.entry(ctx).or_insert(dev.max(0));
            }
            if dev >= 0 {
                devices.insert(dev);
            }
        }
        for mapping in self.mappings.values() {
            for desc in &mapping.access {
                if desc.location.type_ == CUmemLocationType::CU_MEM_LOCATION_TYPE_DEVICE
                    && desc.location.id >= 0
                {
                    devices.insert(desc.location.id);
                }
            }
        }
        (contexts, devices)
    }

    /// Synchronize every tracked CUDA context and active primary context before unmapping
    /// multicast aliases or reading carrier-backed allocations on non-blocking streams.
    pub(crate) fn synchronize_tracked_contexts(&self) -> Result<()> {
        if self.memblocks.is_empty()
            && self.malloc_regions.is_empty()
            && self.malloc_peers.is_empty()
            && self.retained_peer_primary_contexts.is_empty()
        {
            return Ok(());
        }
        let (contexts, mut devices) = self.collect_tracked_contexts_and_devices();
        let mut count = 0i32;
        if unsafe { crate::driver::cuDeviceGetCount(&mut count) }.is_ok() && count > 0 {
            for dev in 0..count {
                devices.insert(dev);
            }
        }
        let mut synced = BTreeSet::new();
        for (ctx, fallback_dev) in contexts {
            crate::driver::Context::run(ctx, fallback_dev, || unsafe {
                crate::driver::cuCtxSynchronize()
            })?;
            synced.insert(ctx);
        }
        for dev in devices {
            let mut flags = 0u32;
            let mut active = 0i32;
            if unsafe { crate::driver::cuDevicePrimaryCtxGetState(dev, &mut flags, &mut active) }
                .is_ok()
                && active != 0
            {
                crate::driver::Context::run(0, dev, || {
                    let current = crate::driver::context()?;
                    if synced.insert(current) {
                        unsafe { crate::driver::cuCtxSynchronize() }?;
                    }
                    Ok(())
                })?;
            }
        }
        Ok(())
    }

    /// Save carrier-backed GPU allocations to an external sidecar file received over
    /// SCM_RIGHTS so CRIU never captures GPU carrier pages in process memory.
    pub fn save_sidecar_lifecycle(
        &mut self,
        sidecar_file: std::fs::File,
        watermark_file: Option<std::fs::File>,
    ) -> Result<u64> {
        use super::host_carrier::Arena;
        let next_phase = self.phase.next(Operation::SaveAllocations)?;
        self.synchronize_tracked_contexts()?;
        let (allocations, bytes) = self.collect_owned_carrier_allocations()?;
        self.arena = Arena::save_sidecar(&allocations, sidecar_file, watermark_file)?;
        self.phase = next_phase;
        Ok(bytes)
    }

    /// Restore carrier-backed GPU allocations from an external sidecar file received over
    /// SCM_RIGHTS, punching tmpfs holes as batches complete when punch_holes is true.
    pub fn load_sidecar_lifecycle(
        &mut self,
        sidecar_file: std::fs::File,
        punch_holes: bool,
    ) -> Result<u64> {
        use super::host_carrier::AllocationContent;
        let next_phase = self.phase.next(Operation::LoadAllocations)?;
        self.invalidate_malloc_layouts();
        crate::driver::refresh_export_device_instance_map(&self.source_device_instances)?;
        let mut allocations: Vec<_> = self
            .memblocks
            .values()
            .filter_map(Memblock::unicast)
            .filter(|a| {
                a.uses_host_carrier()
                    && self.checkpoint_owners.get(&a.reference.id) == Some(&self.namespace_pid)
            })
            .map(|a| {
                let mut content = AllocationContent::from(a);
                if a.properties.location.type_ == CUmemLocationType::CU_MEM_LOCATION_TYPE_HOST_NUMA
                {
                    content.mapped_devices =
                        mapped_devices_for_allocation(&self.mappings, &a.reference.id);
                }
                content
            })
            .collect();
        let bytes = allocations.iter().try_fold(0u64, |sum, a| {
            sum.checked_add(a.size as u64)
                .ok_or(CUDA_ERROR_OUT_OF_MEMORY)
        })?;
        if let Some(arena) = &self.arena {
            arena.load_sidecar(&mut allocations, sidecar_file, punch_holes)?;
        } else if !allocations.is_empty() {
            return Err(Error::from(CUDA_ERROR_INVALID_VALUE));
        } else {
            drop(sidecar_file);
        }
        for allocation in allocations {
            let target = self
                .memblocks
                .get_mut(&allocation.id)
                .and_then(Memblock::unicast_mut)
                .ok_or(CUDA_ERROR_INVALID_HANDLE)?;
            target.driver = allocation.driver;
            if target.properties.location.type_ == CUmemLocationType::CU_MEM_LOCATION_TYPE_HOST_NUMA
                && target.properties.location.id != allocation.properties.location.id
            {
                let new_numa_id = allocation.properties.location.id;
                target.properties.location.id = new_numa_id;
                for mapping in self.mappings.values_mut().filter(|m| m.id == allocation.id) {
                    remap_mapping_host_numa_access(&mut mapping.access, new_numa_id);
                }
            }
        }
        self.remap(Participants::Owners)?;
        self.phase = next_phase;
        Ok(bytes)
    }

    /// Call after phase validation. A failure during state changes terminates the
    /// process.
    pub fn lifecycle(&mut self, operation: Operation) -> Result<u64> {
        use super::host_carrier::AllocationContent;
        let next_phase = self.phase.next(operation)?;
        let mut bytes = 0u64;
        match operation {
            Operation::PrepareMulticast => {
                self.synchronize_tracked_contexts()?;
                if self.source_device_instances.is_empty() {
                    self.source_device_instances =
                        crate::driver::capture_source_device_instances()?;
                }
                super::multicast::prepare(self)?;
            }
            Operation::SaveAllocations => {
                self.synchronize_tracked_contexts()?;
                let (allocations, saved_bytes) = self.collect_owned_carrier_allocations()?;
                if !allocations.is_empty() {
                    return Err(Error::from(CUDA_ERROR_INVALID_VALUE));
                }
                bytes = saved_bytes;
                self.arena = None;
            }
            Operation::PrepareUnicast => {
                export_cache()?.retire_all_for_checkpoint()?;
                for allocation in self
                    .memblocks
                    .values_mut()
                    .filter_map(Memblock::unicast_mut)
                    .filter(|a| a.uses_host_carrier())
                {
                    // These context-independent VMM operations run directly to avoid
                    // creating and destroying a primary context for every allocation in
                    // a process without a context.
                    for mapping in self
                        .mappings
                        .values_mut()
                        .filter(|m| m.id == allocation.reference.id)
                    {
                        unsafe { crate::driver::cuMemUnmap(mapping.address, mapping.size) }?;
                    }
                    if let Some(driver) = allocation.driver {
                        unsafe { crate::driver::cuMemRelease(driver) }?;
                        allocation.driver = None;
                    }
                }
                crate::driver::reset_export_device_instance_map();
            }
            Operation::LoadAllocations => {
                // A restored process may now run on a different GPU or driver.
                // Non-empty owned carriers always load via LoadSidecarAllocations.
                self.invalidate_malloc_layouts();
                crate::driver::refresh_export_device_instance_map(&self.source_device_instances)?;
                let allocations: Vec<_> = self
                    .memblocks
                    .values()
                    .filter_map(Memblock::unicast)
                    .filter(|a| {
                        a.uses_host_carrier()
                            && self.checkpoint_owners.get(&a.reference.id)
                                == Some(&self.namespace_pid)
                    })
                    .map(AllocationContent::from)
                    .collect();
                if !allocations.is_empty() || self.arena.is_some() {
                    return Err(Error::from(CUDA_ERROR_INVALID_VALUE));
                }
                self.remap(Participants::Owners)?;
            }
            Operation::RestoreUnicast => {
                let mut remapped_host_numa: Vec<(AllocationId, i32)> = Vec::new();
                for allocation in self
                    .memblocks
                    .values_mut()
                    .filter_map(Memblock::unicast_mut)
                    .filter(|a| {
                        a.uses_host_carrier()
                            && self.checkpoint_owners.get(&a.reference.id)
                                != Some(&self.namespace_pid)
                    })
                {
                    let owner = self.checkpoint_owners[&allocation.reference.id];
                    let (raw, metadata) = sharing::request_export(allocation.reference, owner)
                        .map_err(Error::PeerExport)?;
                    let sharing::ExportMetadata::Unicast { size, location } = metadata else {
                        return Err(Error::from(CUDA_ERROR_INVALID_HANDLE));
                    };
                    if size != allocation.size {
                        return Err(Error::from(CUDA_ERROR_INVALID_HANDLE));
                    }
                    allocation.driver = Some(crate::driver::import_posix(raw.as_fd())?);
                    if allocation.properties.location.type_
                        == CUmemLocationType::CU_MEM_LOCATION_TYPE_HOST_NUMA
                        && location.location_type
                            == CUmemLocationType::CU_MEM_LOCATION_TYPE_HOST_NUMA as u32
                        && allocation.properties.location.id != location.id
                    {
                        allocation.properties.location.id = location.id;
                        remapped_host_numa.push((allocation.reference.id, location.id));
                    }
                }
                for (alloc_id, new_numa_id) in remapped_host_numa {
                    for mapping in self.mappings.values_mut().filter(|m| m.id == alloc_id) {
                        remap_mapping_host_numa_access(&mut mapping.access, new_numa_id);
                    }
                }
                self.remap(Participants::Importers)?;
            }
            Operation::RestoreMulticastCreators
            | Operation::RestoreMulticastImporters
            | Operation::RestoreMulticastDevices
            | Operation::RestoreMulticastBindings => super::multicast::restore(self, operation)?,
        }
        self.phase = next_phase;
        if self.phase == Phase::Active {
            runtime::resume_hooks();
        }
        Ok(bytes)
    }

    fn remap(&mut self, participants: Participants) -> Result<()> {
        for allocation in self
            .memblocks
            .values_mut()
            .filter_map(Memblock::unicast_mut)
        {
            let owned_here =
                self.checkpoint_owners.get(&allocation.reference.id) == Some(&self.namespace_pid);
            if allocation.uses_host_carrier()
                && owned_here == (participants == Participants::Owners)
            {
                restore_allocation(
                    allocation,
                    &mut self.mappings,
                    participants,
                    &mut self.retained_peer_primary_contexts,
                )?;
            }
        }
        Ok(())
    }
}

fn mapped_devices_for_allocation(mappings: &BTreeMap<u64, Mapping>, id: &AllocationId) -> Vec<i32> {
    let mut devices = Vec::new();
    for mapping in mappings.values().filter(|m| &m.id == id) {
        for desc in &mapping.access {
            if desc.location.type_ == CUmemLocationType::CU_MEM_LOCATION_TYPE_DEVICE
                && desc.flags != CUmemAccess_flags::CU_MEM_ACCESS_FLAGS_PROT_NONE
                && !devices.contains(&desc.location.id)
            {
                devices.push(desc.location.id);
            }
        }
    }
    devices
}

fn remap_mapping_host_numa_access(access: &mut Vec<CUmemAccessDesc>, new_numa_id: i32) {
    let mut updated = false;
    for desc in access.iter_mut() {
        if desc.location.type_ == CUmemLocationType::CU_MEM_LOCATION_TYPE_HOST_NUMA
            && desc.location.id != new_numa_id
        {
            desc.location.id = new_numa_id;
            updated = true;
        }
    }
    if updated {
        let mut deduped: Vec<CUmemAccessDesc> = Vec::with_capacity(access.len());
        for desc in access.drain(..) {
            if let Some(existing) = deduped.iter_mut().find(|d| {
                d.location.type_ == desc.location.type_ && d.location.id == desc.location.id
            }) {
                if (desc.flags as u32) > (existing.flags as u32) {
                    existing.flags = desc.flags;
                }
            } else {
                deduped.push(desc);
            }
        }
        *access = deduped;
    }
}

fn ensure_host_numa_context(
    target_numa_id: i32,
    retained_peer_contexts: &mut BTreeMap<i32, usize>,
) -> Result<Option<(i32, usize)>> {
    for dev in 0..16 {
        let Some(dev_numa) = super::host_carrier::query_device_host_numa_id(dev) else {
            break;
        };
        if dev_numa == target_numa_id {
            let ctx = ensure_retained_primary_context(retained_peer_contexts, dev)?;
            return Ok(Some((dev, ctx)));
        }
    }
    Ok(None)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Participants {
    Owners,
    Importers,
}

fn parse_restore_enable_peer_flag(raw: Option<&str>) -> bool {
    let Some(trimmed) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return true;
    };
    !(trimmed == "0"
        || trimmed.eq_ignore_ascii_case("false")
        || trimmed.eq_ignore_ascii_case("no")
        || trimmed.eq_ignore_ascii_case("off"))
}

fn restore_enable_peer_on_invalid_device() -> bool {
    static ENABLED: OnceLock<bool> = OnceLock::new();
    *ENABLED.get_or_init(|| {
        let raw = std::env::var("CUINTERPOSE_RESTORE_ENABLE_PEER_ON_INVALID_DEVICE").ok();
        parse_restore_enable_peer_flag(raw.as_deref())
    })
}

fn ensure_retained_primary_context(
    retained: &mut BTreeMap<i32, usize>,
    device: i32,
) -> Result<usize> {
    if let Some(&ctx) = retained.get(&device) {
        return Ok(ctx);
    }
    let mut raw = std::ptr::null_mut();
    unsafe { crate::driver::cuDevicePrimaryCtxRetain(&mut raw, device) }?;
    let ctx = raw as usize;
    retained.insert(device, ctx);
    Ok(ctx)
}

fn enable_peer_ignore_already(peer: usize) -> Result<()> {
    match unsafe { crate::driver::cuCtxEnablePeerAccess(peer as CUcontext, 0) } {
        Ok(()) | Err(Error::Cuda(CUDA_ERROR_PEER_ACCESS_ALREADY_ENABLED)) => Ok(()),
        Err(err) => Err(err),
    }
}

/// On PCIe GPUs such as Blackwell RTX PRO 6000 (g4-standard-384), restoring a CUDA
/// process with `--device-map` across nodes leaves PCIe BAR1 P2P state uninitialized for
/// VMM POSIX-FD imports in processes that never called `cuCtxEnablePeerAccess`, causing
/// `cuMemSetAccess` to fail with `CUDA_ERROR_INVALID_DEVICE`. Lazily retaining the owner
/// and target primary contexts and enabling peer access initializes the driver's P2P
/// state so `cuMemSetAccess` and subsequent NCCL kernels succeed without affecting
/// NVSwitch or single-GPU paths.
fn enable_peer_access_for_mapping(
    allocation: &Allocation,
    access: &[CUmemAccessDesc],
    retained_peer_contexts: &mut BTreeMap<i32, usize>,
) -> Result<bool> {
    if !restore_enable_peer_on_invalid_device()
        || allocation.properties.location.type_ != CUmemLocationType::CU_MEM_LOCATION_TYPE_DEVICE
    {
        return Ok(false);
    }
    let owner_dev = allocation.properties.location.id;
    let mut enabled_any = false;
    for desc in access {
        if desc.location.type_ != CUmemLocationType::CU_MEM_LOCATION_TYPE_DEVICE
            || desc.location.id == owner_dev
            || desc.flags == CUmemAccess_flags::CU_MEM_ACCESS_FLAGS_PROT_NONE
        {
            continue;
        }
        let peer_dev = desc.location.id;
        let owner_ctx = ensure_retained_primary_context(retained_peer_contexts, owner_dev)?;
        let peer_ctx = ensure_retained_primary_context(retained_peer_contexts, peer_dev)?;
        crate::driver::Context::run(peer_ctx, peer_dev, || enable_peer_ignore_already(owner_ctx))?;
        let _ = crate::driver::Context::run(owner_ctx, owner_dev, || {
            enable_peer_ignore_already(peer_ctx)
        });
        if allocation.context != 0
            && allocation.context != peer_ctx
            && allocation.context != owner_ctx
        {
            let _ = crate::driver::Context::run(allocation.context, peer_dev, || {
                enable_peer_ignore_already(owner_ctx)
            });
        }
        enabled_any = true;
    }
    Ok(enabled_any)
}

fn restore_allocation(
    allocation: &mut Allocation,
    mappings: &mut BTreeMap<u64, Mapping>,
    participants: Participants,
    retained_peer_contexts: &mut BTreeMap<i32, usize>,
) -> Result<()> {
    let driver = allocation.driver.ok_or(CUDA_ERROR_INVALID_HANDLE)?;
    for mapping in mappings
        .values_mut()
        .filter(|m| m.id == allocation.reference.id)
    {
        unsafe {
            crate::driver::cuMemMap(mapping.address, mapping.size, mapping.offset, driver, 0)
        }
        .inspect_err(|err| {
            eprintln!(
                "cuinterpose: cuMemMap failed (addr=0x{:x}, size={}, alloc_loc={:?}:{}): {err}",
                mapping.address,
                mapping.size,
                allocation.properties.location.type_,
                allocation.properties.location.id,
            );
        })?;
        if !mapping.access.is_empty() {
            let mut set_result = unsafe {
                crate::driver::cuMemSetAccess(
                    mapping.address,
                    mapping.size,
                    mapping.access.as_ptr(),
                    mapping.access.len(),
                )
            };
            if matches!(set_result, Err(Error::Cuda(CUDA_ERROR_INVALID_DEVICE)))
                && matches!(
                    enable_peer_access_for_mapping(
                        allocation,
                        &mapping.access,
                        retained_peer_contexts,
                    ),
                    Ok(true)
                )
            {
                set_result = unsafe {
                    crate::driver::cuMemSetAccess(
                        mapping.address,
                        mapping.size,
                        mapping.access.as_ptr(),
                        mapping.access.len(),
                    )
                };
            }
            if matches!(
                set_result,
                Err(Error::Cuda(
                    CUDA_ERROR_INVALID_VALUE | CUDA_ERROR_INVALID_DEVICE
                ))
            ) && allocation.properties.location.type_
                == CUmemLocationType::CU_MEM_LOCATION_TYPE_HOST_NUMA
            {
                if let Ok(Some((dev, ctx))) = ensure_host_numa_context(
                    allocation.properties.location.id,
                    retained_peer_contexts,
                ) {
                    set_result = crate::driver::Context::run(ctx, dev, || unsafe {
                        crate::driver::cuMemSetAccess(
                            mapping.address,
                            mapping.size,
                            mapping.access.as_ptr(),
                            mapping.access.len(),
                        )
                    });
                }
                if matches!(
                    set_result,
                    Err(Error::Cuda(
                        CUDA_ERROR_INVALID_VALUE | CUDA_ERROR_INVALID_DEVICE
                    ))
                ) {
                    let mut fallback_nodes = Vec::new();
                    for desc in &mapping.access {
                        if desc.location.type_ == CUmemLocationType::CU_MEM_LOCATION_TYPE_DEVICE
                            && let Some(n) =
                                super::host_carrier::query_device_host_numa_id(desc.location.id)
                            && !fallback_nodes.contains(&n)
                        {
                            fallback_nodes.push(n);
                        }
                    }
                    if let Some(n) = super::host_carrier::query_device_host_numa_id(0)
                        && !fallback_nodes.contains(&n)
                    {
                        fallback_nodes.push(n);
                    }
                    for n in super::host_carrier::online_host_numa_nodes() {
                        if !fallback_nodes.contains(&n) {
                            fallback_nodes.push(n);
                        }
                    }
                    if !fallback_nodes.contains(&0) {
                        fallback_nodes.push(0);
                    }
                    for cand_node in fallback_nodes {
                        let mut trial_access = mapping.access.clone();
                        remap_mapping_host_numa_access(&mut trial_access, cand_node);
                        if trial_access == mapping.access {
                            continue;
                        }
                        let trial_res = unsafe {
                            crate::driver::cuMemSetAccess(
                                mapping.address,
                                mapping.size,
                                trial_access.as_ptr(),
                                trial_access.len(),
                            )
                        };
                        if trial_res.is_ok() {
                            eprintln!(
                                "cuinterpose: remapped HOST_NUMA mapping access at 0x{:x} to node {}",
                                mapping.address, cand_node,
                            );
                            mapping.access = trial_access;
                            set_result = Ok(());
                            break;
                        }
                    }
                }
            }
            set_result.inspect_err(|err| {
                let targets: Vec<_> = mapping
                    .access
                    .iter()
                    .map(|d| (d.location.type_, d.location.id, d.flags))
                    .collect();
                eprintln!(
                    "cuinterpose: cuMemSetAccess failed (addr=0x{:x}, size={}, alloc_loc={:?}:{}, targets={targets:?}): {err}",
                    mapping.address,
                    mapping.size,
                    allocation.properties.location.type_,
                    allocation.properties.location.id,
                );
            })?;
        }
    }
    if participants == Participants::Owners && allocation.shared {
        let fd = crate::driver::export_posix(driver)?;
        export_cache()?.insert(
            allocation.reference,
            fd,
            sharing::ExportMetadata::Unicast {
                size: allocation.size,
                location: location_metadata(allocation.properties.location),
            },
        )?;
    }
    if allocation.refcounts.handle_entries == 0 && allocation.refcounts.multicast_bindings == 0 {
        unsafe { crate::driver::cuMemRelease(driver) }?;
        allocation.driver = None;
    }
    Ok(())
}

pub(crate) enum ControlOutcome {
    Reply(std::result::Result<Reply, String>),
    Fatal(String),
}

fn complete_lifecycle(
    namespace_pid: cuinterpose_protocol::NamespacePid,
    operation: Operation,
    result: Result<u64>,
) -> ControlOutcome {
    match result {
        Ok(bytes) => ControlOutcome::Reply(Ok(Reply::Completed { operation, bytes })),
        Err(error) => {
            runtime::mark_runtime_failed();
            let message = format!(
                "unrecoverable {operation:?} failure in participant {namespace_pid}: {error}"
            );
            eprintln!("cuinterpose: unrecoverable state change: {message}");
            ControlOutcome::Fatal(message)
        }
    }
}

pub(crate) fn inspect() -> std::result::Result<Reply, String> {
    let state = runtime::try_get(runtime::hook_pause_timeout()).map_err(|error| match error {
        Error::Cuda(_) => format!("cannot inspect current CUDA state: {error}"),
        _ => "cuinterpose state is unavailable".into(),
    })?;
    Ok(Reply::Inspection {
        records: state
            .inspect()
            .map_err(|error| format!("cannot inspect current CUDA state: {error}"))?,
        worker_tids: runtime::worker_tids(),
    })
}

pub(crate) fn begin_with_uploader_reserve(
    uploader_reserve_mib: Option<u64>,
) -> std::result::Result<Reply, String> {
    let mut state =
        runtime::try_get(runtime::hook_pause_timeout()).map_err(|error| match error {
            Error::Cuda(_) => format!("application is not ready for checkpoint: {error}"),
            _ => "cuinterpose state is unavailable".into(),
        })?;
    let records = state
        .begin_checkpoint()
        .map_err(|error| format!("application is not ready for checkpoint: {error}"))?;
    super::host_carrier::reset_or_set_dynamic_uploader_reserve_mib(uploader_reserve_mib);
    super::host_carrier::reset_or_set_dynamic_peer_count(None);
    Ok(Reply::Inspection {
        records,
        worker_tids: runtime::worker_tids(),
    })
}

pub(crate) fn pause_hooks() -> std::result::Result<Reply, String> {
    runtime::pause_hooks(runtime::hook_pause_timeout())
        .map(|()| Reply::HookGate {
            paused: true,
            worker_tids: runtime::worker_tids(),
        })
        .map_err(|error| format!("cannot pause cuinterpose hooks: {error}"))
}

pub(crate) fn resume_hooks() -> std::result::Result<Reply, String> {
    let state = runtime::try_get(runtime::hook_pause_timeout())
        .map_err(|error| format!("cannot resume cuinterpose hooks: {error}"))?;
    if state.phase != Phase::Active {
        return Err("cannot resume cuinterpose hooks while checkpoint is active".into());
    }
    drop(state);
    runtime::resume_hooks();
    Ok(Reply::HookGate {
        paused: false,
        worker_tids: runtime::worker_tids(),
    })
}

pub(crate) fn execute(operation: Operation) -> ControlOutcome {
    if operation == Operation::SaveAllocations {
        return ControlOutcome::Reply(Err(
            "SaveAllocations requires the checkpoint owner plan".into()
        ));
    }
    let mut state = match runtime::get() {
        Ok(state) => state,
        Err(_) => return ControlOutcome::Reply(Err("cuinterpose state is unavailable".into())),
    };
    if let Err(error) = state.phase.next(operation) {
        return ControlOutcome::Reply(Err(format!("{operation:?}: {error}")));
    }
    let namespace_pid = state.namespace_pid;
    let result = state.lifecycle(operation);
    drop(state);
    complete_lifecycle(namespace_pid, operation, result)
}

pub(crate) fn save_allocations(owners: &[cuinterpose_protocol::AllocationOwner]) -> ControlOutcome {
    let mut state = match runtime::get() {
        Ok(state) => state,
        Err(_) => return ControlOutcome::Reply(Err("cuinterpose state is unavailable".into())),
    };
    let operation = Operation::SaveAllocations;
    if let Err(error) = state.phase.next(operation) {
        return ControlOutcome::Reply(Err(format!("{operation:?}: {error}")));
    }
    if let Err(error) = state.select_checkpoint_owners(owners) {
        return ControlOutcome::Reply(Err(format!("{operation:?}: invalid owner plan: {error}")));
    }
    let namespace_pid = state.namespace_pid;
    let result = state.lifecycle(operation);
    drop(state);
    complete_lifecycle(namespace_pid, operation, result)
}

pub(crate) fn save_sidecar_allocations(
    owners: &[cuinterpose_protocol::AllocationOwner],
    sidecar_file: std::fs::File,
    watermark_file: Option<std::fs::File>,
    uploader_reserve_mib: Option<u64>,
    active_peers: Option<u32>,
) -> ControlOutcome {
    let mut state = match runtime::get() {
        Ok(state) => state,
        Err(_) => {
            drop(sidecar_file);
            drop(watermark_file);
            return ControlOutcome::Reply(Err("cuinterpose state is unavailable".into()));
        }
    };
    let operation = Operation::SaveAllocations;
    if let Err(error) = state.phase.next(operation) {
        drop(sidecar_file);
        drop(watermark_file);
        return ControlOutcome::Reply(Err(format!("{operation:?}: {error}")));
    }
    if let Err(error) = state.select_checkpoint_owners(owners) {
        drop(sidecar_file);
        drop(watermark_file);
        return ControlOutcome::Reply(Err(format!("{operation:?}: invalid owner plan: {error}")));
    }
    super::host_carrier::set_dynamic_uploader_reserve_mib(uploader_reserve_mib);
    super::host_carrier::reset_or_set_dynamic_peer_count(active_peers);
    let namespace_pid = state.namespace_pid;
    let result = state.save_sidecar_lifecycle(sidecar_file, watermark_file);
    drop(state);
    complete_lifecycle(namespace_pid, operation, result)
}

pub(crate) fn load_sidecar_allocations(
    sidecar_file: std::fs::File,
    punch_holes: bool,
    active_peers: Option<u32>,
) -> ControlOutcome {
    let mut state = match runtime::get() {
        Ok(state) => state,
        Err(_) => {
            drop(sidecar_file);
            return ControlOutcome::Reply(Err("cuinterpose state is unavailable".into()));
        }
    };
    let operation = Operation::LoadAllocations;
    if let Err(error) = state.phase.next(operation) {
        drop(sidecar_file);
        return ControlOutcome::Reply(Err(format!("{operation:?}: {error}")));
    }
    super::host_carrier::reset_or_set_dynamic_peer_count(active_peers);
    let namespace_pid = state.namespace_pid;
    let result = state.load_sidecar_lifecycle(sidecar_file, punch_holes);
    drop(state);
    complete_lifecycle(namespace_pid, operation, result)
}

/// Keep the carrier until the successful LOAD reply has been sent.
pub(crate) fn load_acknowledged() {
    runtime::release_host_arena();
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::memory::VirtualAllocationHandle;
    use cudarc::driver::sys::{
        CUmemAllocationHandleType, CUmemAllocationProp, CUmemAllocationType, CUmemLocation,
    };
    use cuinterpose_protocol::{AllocationOwner, AllocationReference};

    fn add_allocation(state: &mut ProcessState, id: [u8; 16], shared: bool) -> AllocationReference {
        let reference = AllocationReference {
            id,
            creator_pid: 17,
        };
        state
            .adopt_unicast(Allocation {
                reference,
                refcounts: Default::default(),
                driver: None,
                size: 8192,
                properties: CUmemAllocationProp {
                    type_: CUmemAllocationType::CU_MEM_ALLOCATION_TYPE_PINNED,
                    requestedHandleTypes:
                        CUmemAllocationHandleType::CU_MEM_HANDLE_TYPE_POSIX_FILE_DESCRIPTOR,
                    location: CUmemLocation {
                        type_: CUmemLocationType::CU_MEM_LOCATION_TYPE_DEVICE,
                        id: 0,
                    },
                    ..unsafe { std::mem::zeroed() }
                },
                shared,
                promoted_for_carrier: false,
                peer_access_granted: false,
                home_device: Some(0),
                context: 0,
            })
            .unwrap();
        reference
    }

    #[test]
    fn invalid_owner_plans_leave_the_existing_plan_unchanged() {
        let mut state = ProcessState::new(41);
        let shared = add_allocation(&mut state, [1; 16], true);
        let private = add_allocation(&mut state, [2; 16], false);
        let owner = AllocationOwner {
            allocation: shared,
            owner_pid: 41,
        };
        state.select_checkpoint_owners(&[owner]).unwrap();
        let original = state.checkpoint_owners.clone();
        for plan in [
            vec![],
            vec![owner, owner],
            vec![AllocationOwner {
                owner_pid: 0,
                ..owner
            }],
            vec![AllocationOwner {
                allocation: AllocationReference {
                    creator_pid: 99,
                    ..shared
                },
                ..owner
            }],
            vec![AllocationOwner {
                allocation: AllocationReference {
                    id: [3; 16],
                    ..shared
                },
                ..owner
            }],
            vec![
                owner,
                AllocationOwner {
                    allocation: private,
                    ..owner
                },
            ],
        ] {
            assert!(
                state.select_checkpoint_owners(&plan).is_err(),
                "accepted {plan:?}"
            );
            assert_eq!(state.checkpoint_owners, original);
        }
    }

    #[test]
    fn inspect_rejects_mapping_without_backing() {
        let mut state = ProcessState::new(41);
        let id = [1; 16];
        let handle = super::super::VirtualAllocationHandle::from_raw(
            super::super::VirtualAllocationHandle::TAG | 1,
        )
        .unwrap();
        state.mappings.insert(
            4096,
            Mapping {
                id,
                handle,
                address: 4096,
                size: 4096,
                offset: 0,
                access: Vec::new(),
                flags: 0,
            },
        );
        assert!(matches!(
            state.inspect(),
            Err(Error::Cuda(CUDA_ERROR_INVALID_HANDLE))
        ));
    }

    #[test]
    fn checkpoint_entry_requires_idle_calls_and_runs_once() {
        let mut state = ProcessState::new(41);
        state.unlocked_driver_calls = 1;
        assert!(matches!(
            state.begin_checkpoint(),
            Err(Error::Cuda(CUDA_ERROR_NOT_READY))
        ));
        assert_eq!(state.phase, Phase::Active);
        state.unlocked_driver_calls = 0;
        assert!(state.begin_checkpoint().unwrap().is_empty());
        assert_eq!(state.phase, Phase::Checkpointing);
        assert!(matches!(
            state.begin_checkpoint(),
            Err(Error::Cuda(CUDA_ERROR_NOT_READY))
        ));
        assert!(matches!(
            state.new_reference(),
            Err(Error::Cuda(CUDA_ERROR_NOT_READY))
        ));
    }

    #[test]
    fn restore_invalidates_device_properties() {
        let mut state = ProcessState::new(41);
        state.malloc_layouts.insert(0, Some((4096, 1)));
        state.phase = Phase::UnicastPrepared;
        state.lifecycle(Operation::LoadAllocations).unwrap();
        assert_eq!(state.malloc_layouts.get(&0), Some(&None));
    }

    #[test]
    fn restore_unshared_carrier_owner_skips_posix_export() {
        let mut state = ProcessState::new(41);
        let reference = AllocationReference {
            id: [9; 16],
            creator_pid: 41,
        };
        state
            .adopt_unicast(Allocation {
                reference,
                refcounts: Default::default(),
                driver: Some(0x1234),
                size: 2 * 1024 * 1024,
                properties: CUmemAllocationProp {
                    type_: CUmemAllocationType::CU_MEM_ALLOCATION_TYPE_PINNED,
                    requestedHandleTypes: CUmemAllocationHandleType::CU_MEM_HANDLE_TYPE_NONE,
                    location: CUmemLocation {
                        type_: CUmemLocationType::CU_MEM_LOCATION_TYPE_DEVICE,
                        id: 0,
                    },
                    ..unsafe { std::mem::zeroed() }
                },
                shared: false,
                promoted_for_carrier: false,
                peer_access_granted: true,
                home_device: Some(0),
                context: 0,
            })
            .unwrap();
        state
            .select_checkpoint_owners(&[AllocationOwner {
                allocation: reference,
                owner_pid: 41,
            }])
            .unwrap();
        let mut mappings = state.mappings.clone();
        let mut retained = BTreeMap::new();
        let allocation = state
            .memblocks
            .get_mut(&reference.id)
            .and_then(Memblock::unicast_mut)
            .unwrap();
        restore_allocation(
            allocation,
            &mut mappings,
            Participants::Owners,
            &mut retained,
        )
        .unwrap();
        assert_eq!(allocation.driver, Some(0x1234));
    }

    #[test]
    fn remap_mapping_host_numa_access_updates_host_numa_and_preserves_devices() {
        let mut access = vec![
            CUmemAccessDesc {
                location: CUmemLocation {
                    type_: CUmemLocationType::CU_MEM_LOCATION_TYPE_DEVICE,
                    id: 2,
                },
                flags: CUmemAccess_flags::CU_MEM_ACCESS_FLAGS_PROT_READWRITE,
            },
            CUmemAccessDesc {
                location: CUmemLocation {
                    type_: CUmemLocationType::CU_MEM_LOCATION_TYPE_HOST_NUMA,
                    id: 1,
                },
                flags: CUmemAccess_flags::CU_MEM_ACCESS_FLAGS_PROT_READ,
            },
            CUmemAccessDesc {
                location: CUmemLocation {
                    type_: CUmemLocationType::CU_MEM_LOCATION_TYPE_HOST_NUMA,
                    id: 0,
                },
                flags: CUmemAccess_flags::CU_MEM_ACCESS_FLAGS_PROT_READWRITE,
            },
        ];
        remap_mapping_host_numa_access(&mut access, 0);
        assert_eq!(access.len(), 2);
        assert_eq!(
            access[0].location.type_,
            CUmemLocationType::CU_MEM_LOCATION_TYPE_DEVICE
        );
        assert_eq!(access[0].location.id, 2);
        assert_eq!(
            access[1].location.type_,
            CUmemLocationType::CU_MEM_LOCATION_TYPE_HOST_NUMA
        );
        assert_eq!(access[1].location.id, 0);
        assert_eq!(
            access[1].flags,
            CUmemAccess_flags::CU_MEM_ACCESS_FLAGS_PROT_READWRITE
        );

        let id = [7u8; 16];
        let mut mappings = BTreeMap::new();
        mappings.insert(
            0x1000,
            Mapping {
                id,
                handle: VirtualAllocationHandle::from_raw(VirtualAllocationHandle::TAG | 1)
                    .unwrap(),
                address: 0x1000,
                size: 4096,
                offset: 0,
                access,
                flags: 0,
            },
        );
        assert_eq!(mapped_devices_for_allocation(&mappings, &id), vec![2]);
    }

    #[test]
    fn restore_enable_peer_flag_defaults_true_and_parses_overrides() {
        assert!(parse_restore_enable_peer_flag(None));
        assert!(parse_restore_enable_peer_flag(Some("")));
        assert!(parse_restore_enable_peer_flag(Some("1")));
        assert!(parse_restore_enable_peer_flag(Some("true")));
        assert!(!parse_restore_enable_peer_flag(Some("0")));
        assert!(!parse_restore_enable_peer_flag(Some("false")));
        assert!(!parse_restore_enable_peer_flag(Some("OFF")));
    }

    #[test]
    fn tracked_context_collection_covers_memblocks_mallocs_peers_and_retained_contexts() {
        use crate::memory::ipc::MallocRegion;

        let mut state = ProcessState::new(41);
        assert!(state.synchronize_tracked_contexts().is_ok());

        let reference = add_allocation(&mut state, [11; 16], true);
        state
            .memblocks
            .get_mut(&reference.id)
            .unwrap()
            .unicast_mut()
            .unwrap()
            .context = 0x1000;
        let h = VirtualAllocationHandle::from_raw(VirtualAllocationHandle::TAG | 9).unwrap();
        state.malloc_regions.insert(
            0x2000_0000,
            MallocRegion::for_test(h, 4096, 4096, 0x2000, 0),
        );
        state
            .malloc_peers
            .insert(0x3000, BTreeMap::from([(0x4000, 3)]));
        state.retained_peer_primary_contexts.insert(5, 0x5000);

        let (contexts, devices) = state.collect_tracked_contexts_and_devices();
        assert_eq!(
            contexts.keys().copied().collect::<Vec<_>>(),
            vec![0x1000, 0x2000, 0x3000, 0x4000, 0x5000]
        );
        assert_eq!(devices.into_iter().collect::<Vec<_>>(), vec![0, 3, 5]);
    }

    #[test]
    fn cuda_graphs_reject_shared_or_peer_allocs() {
        let _guard = crate::handlers::CUDA_GRAPHS_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        crate::handlers::set_has_cuda_graphs_for_test(false);

        // 1. Promoted-only unicast allocation (shared=false, peer_access_granted=false)
        //    demotes cleanly and succeeds in both inspect() and begin_checkpoint().
        let mut promoted_state = ProcessState::new(41);
        let promoted_ref = add_allocation(&mut promoted_state, [21; 16], false);
        promoted_state
            .memblocks
            .get_mut(&promoted_ref.id)
            .unwrap()
            .unicast_mut()
            .unwrap()
            .promoted_for_carrier = true;

        crate::handlers::set_has_cuda_graphs_for_test(true);
        assert!(promoted_state.inspect().is_ok());
        assert!(promoted_state.begin_checkpoint().is_ok());

        // 2. Shared unicast allocation (shared=true) fails closed with CUDA_ERROR_NOT_SUPPORTED.
        let mut shared_state = ProcessState::new(42);
        add_allocation(&mut shared_state, [22; 16], true);
        assert!(matches!(
            shared_state.inspect(),
            Err(Error::Cuda(CUDA_ERROR_NOT_SUPPORTED))
        ));
        assert!(matches!(
            shared_state.begin_checkpoint(),
            Err(Error::Cuda(CUDA_ERROR_NOT_SUPPORTED))
        ));
        assert_eq!(shared_state.phase, Phase::Active);

        // 3. Explicit peer_access_granted=true allocation fails closed with CUDA_ERROR_NOT_SUPPORTED.
        let mut peer_state = ProcessState::new(43);
        let peer_ref = add_allocation(&mut peer_state, [23; 16], false);
        peer_state
            .memblocks
            .get_mut(&peer_ref.id)
            .unwrap()
            .unicast_mut()
            .unwrap()
            .peer_access_granted = true;
        assert!(matches!(
            peer_state.inspect(),
            Err(Error::Cuda(CUDA_ERROR_NOT_SUPPORTED))
        ));
        assert!(matches!(
            peer_state.begin_checkpoint(),
            Err(Error::Cuda(CUDA_ERROR_NOT_SUPPORTED))
        ));
        assert_eq!(peer_state.phase, Phase::Active);

        // 4. NVLS Multicast memblock fails closed with CUDA_ERROR_NOT_SUPPORTED when CUDA graphs are present.
        let mut mcast_state = ProcessState::new(44);
        mcast_state
            .adopt_multicast([24; 16], 0x9999, unsafe { std::mem::zeroed() }, 0x1000)
            .unwrap();
        assert!(matches!(
            mcast_state.inspect(),
            Err(Error::Cuda(CUDA_ERROR_NOT_SUPPORTED))
        ));
        assert!(matches!(
            mcast_state.begin_checkpoint(),
            Err(Error::Cuda(CUDA_ERROR_NOT_SUPPORTED))
        ));
        assert_eq!(mcast_state.phase, Phase::Active);

        crate::handlers::set_has_cuda_graphs_for_test(false);
        assert!(mcast_state.inspect().is_ok());
    }
}
