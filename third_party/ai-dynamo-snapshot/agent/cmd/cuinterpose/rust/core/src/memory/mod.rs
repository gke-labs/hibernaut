// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES.
// Modifications Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

//! Allocation identity, virtual handle references, and tracked address ranges.

pub(crate) mod checkpoint;
pub(crate) mod context;
pub(crate) mod host_carrier;
pub(crate) mod ipc;
pub(crate) mod multicast;
pub(crate) mod numa;
pub(crate) mod sharing;
pub(crate) mod vmm;

use crate::error::{Error, Result};
use crate::runtime;
use checkpoint::Phase;
use cudarc::driver::sys::CUresult::*;
use cuinterpose_protocol::{AllocationId, AllocationReference, NamespacePid};
use runtime::export_cache;
use std::collections::BTreeMap;
use vmm::{Allocation, Mapping};

/// Allocation handle returned to the application with a private tag.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub struct VirtualAllocationHandle(u64);

impl VirtualAllocationHandle {
    // CUDA does not reserve this prefix, so callers must terminate if from_driver
    // detects a collision rather than publish an ambiguous handle.
    pub const TAG: u64 = 0xd94d_0000_0000_0000;
    pub const MASK: u64 = 0xffff_0000_0000_0000;

    pub(crate) fn from_raw(handle: u64) -> Option<Self> {
        (handle & Self::MASK == Self::TAG).then_some(Self(handle))
    }

    pub(crate) fn as_raw(self) -> u64 {
        self.0
    }

    /// Handle returned by CUDA. A tagged value would conflict with virtual handles.
    pub(crate) fn from_driver(handle: u64) -> Result<u64> {
        match Self::from_raw(handle) {
            Some(_) => Err(CUDA_ERROR_INVALID_HANDLE.into()),
            None => Ok(handle),
        }
    }

    pub(crate) fn id(self, state: &ProcessState) -> Result<AllocationId> {
        state
            .virtual_allocation_handles
            .get(&self)
            .map(|entry| entry.id)
            .ok_or(CUDA_ERROR_INVALID_HANDLE.into())
    }

    /// CUDA generic allocation handle currently retained for this virtual handle.
    pub(crate) fn driver_handle(self, state: &ProcessState) -> Result<u64> {
        state
            .memblocks
            .get(&self.id(state)?)
            .ok_or(CUDA_ERROR_INVALID_HANDLE)?
            .driver_handle()
    }
}

/// Logical references that keep an allocation registered.
#[derive(Clone, Default)]
pub struct Refcounts {
    /// Distinct live virtual handles, excluding repeated retains of the same handle.
    pub handle_entries: usize,
    pub mappings: usize,
    pub multicast_bindings: usize,
}

/// Physical allocation identified by a generic CUDA handle. Unicast and multicast share
/// ID and virtual handle namespaces while keeping their CUDA properties and restore
/// state in separate variants.
#[derive(Clone)]
pub enum Memblock {
    Unicast(Allocation),
    Multicast(multicast::MulticastObject),
}

impl Memblock {
    pub(crate) fn refcounts(&self) -> &Refcounts {
        match self {
            Self::Unicast(allocation) => &allocation.refcounts,
            Self::Multicast(object) => &object.refcounts,
        }
    }

    pub(crate) fn refcounts_mut(&mut self) -> &mut Refcounts {
        match self {
            Self::Unicast(allocation) => &mut allocation.refcounts,
            Self::Multicast(object) => &mut object.refcounts,
        }
    }

    pub fn unicast(&self) -> Option<&Allocation> {
        match self {
            Self::Unicast(allocation) => Some(allocation),
            _ => None,
        }
    }

    pub fn unicast_mut(&mut self) -> Option<&mut Allocation> {
        match self {
            Self::Unicast(allocation) => Some(allocation),
            _ => None,
        }
    }

    pub fn multicast(&self) -> Option<&multicast::MulticastObject> {
        match self {
            Self::Multicast(object) => Some(object),
            _ => None,
        }
    }

    pub fn multicast_mut(&mut self) -> Option<&mut multicast::MulticastObject> {
        match self {
            Self::Multicast(object) => Some(object),
            _ => None,
        }
    }

    pub(crate) fn reference(&self) -> AllocationReference {
        match self {
            Self::Unicast(allocation) => allocation.reference,
            Self::Multicast(object) => object.reference,
        }
    }

    /// CUDA generic allocation handle currently retained for this memblock.
    pub(crate) fn driver_handle(&self) -> Result<u64> {
        match self {
            Self::Unicast(allocation) => allocation.driver,
            Self::Multicast(object) => object.driver,
        }
        .ok_or(CUDA_ERROR_INVALID_HANDLE.into())
    }
}

pub struct HandleEntry {
    pub id: AllocationId,
    pub references: u64,
}

pub struct ProcessState {
    pub namespace_pid: NamespacePid,
    pub malloc_regions: BTreeMap<u64, ipc::MallocRegion>,
    imported_mallocs: BTreeMap<AllocationId, u64>,
    // Minimum granularity and GPUDirect RDMA flag for the fixed malloc properties.
    malloc_layouts: BTreeMap<i32, Option<(usize, u8)>>,
    // Owning context -> accessing contexts and their device ordinals.
    malloc_peers: BTreeMap<usize, BTreeMap<usize, i32>>,
    pub memblocks: BTreeMap<AllocationId, Memblock>,
    pub virtual_allocation_handles: BTreeMap<VirtualAllocationHandle, HandleEntry>,
    pub mappings: BTreeMap<u64, Mapping>,
    // Memory imported natively from processes outside cuInterpose cannot be
    // reconstructed, so checkpoint requires both maps to be empty.
    pub foreign_handles: BTreeMap<u64, usize>,
    pub foreign_mappings: BTreeMap<u64, usize>,
    pub phase: Phase,
    // Set once per checkpoint after every registry is frozen. Importers can outlive
    // the creator's local references, so the carrier owner is separate from identity.
    pub checkpoint_owners: BTreeMap<AllocationId, NamespacePid>,
    // Primary contexts retained lazily during cross-node restore on PCIe GPUs (such as
    // Blackwell RTX PRO 6000) when cuMemSetAccess requires explicit peer context state.
    pub retained_peer_primary_contexts: BTreeMap<i32, usize>,
    // Pre-checkpoint kernel deviceInstance per container GPU ordinal, preserved across
    // iterative checkpoints so post-restore POSIX VMM imports translate destination
    // deviceInstance values back to libcuda.so.1's cuInit CUdevice table.
    pub source_device_instances: Vec<u32>,
    pub arena: Option<host_carrier::Arena>,
    pub unlocked_driver_calls: usize,
    next_virtual_allocation_handle: u64,
}

impl ProcessState {
    pub(crate) fn new(namespace_pid: NamespacePid) -> Self {
        Self {
            namespace_pid,
            malloc_regions: BTreeMap::new(),
            imported_mallocs: BTreeMap::new(),
            malloc_layouts: BTreeMap::new(),
            malloc_peers: BTreeMap::new(),
            memblocks: BTreeMap::new(),
            virtual_allocation_handles: BTreeMap::new(),
            mappings: BTreeMap::new(),
            foreign_handles: BTreeMap::new(),
            foreign_mappings: BTreeMap::new(),
            next_virtual_allocation_handle: 1,
            phase: Phase::Active,
            checkpoint_owners: BTreeMap::new(),
            retained_peer_primary_contexts: BTreeMap::new(),
            source_device_instances: Vec::new(),
            arena: None,
            unlocked_driver_calls: 0,
        }
    }

    /// Assign the identity used by the shim and its sharing peers.
    pub(crate) fn new_reference(&self) -> Result<AllocationReference> {
        if self.phase != Phase::Active {
            return Err(CUDA_ERROR_NOT_READY.into());
        }
        Ok(AllocationReference {
            creator_pid: self.namespace_pid,
            id: random()?,
        })
    }

    pub(crate) fn mint_virtual_allocation_handle(&mut self, id: AllocationId) -> Result<u64> {
        if self.next_virtual_allocation_handle & VirtualAllocationHandle::MASK != 0 {
            return Err(Error::from(CUDA_ERROR_OUT_OF_MEMORY));
        }
        let handle = VirtualAllocationHandle(
            VirtualAllocationHandle::TAG | self.next_virtual_allocation_handle,
        );
        self.next_virtual_allocation_handle += 1;
        self.virtual_allocation_handles
            .insert(handle, HandleEntry { id, references: 1 });
        Ok(handle.as_raw())
    }

    /// Remove one application reference without changing the handle value retained by
    /// existing mappings.
    pub(crate) fn release_virtual_handle(&mut self, handle: VirtualAllocationHandle) -> Result<()> {
        let entry = self
            .virtual_allocation_handles
            .get_mut(&handle)
            .ok_or(CUDA_ERROR_INVALID_HANDLE)?;
        let id = entry.id;
        entry.references -= 1;
        if entry.references == 0 {
            self.virtual_allocation_handles.remove(&handle);
            self.memblocks
                .get_mut(&id)
                .unwrap()
                .refcounts_mut()
                .handle_entries -= 1;
            runtime::must_complete(self.release_unused_memblock(id));
        }
        Ok(())
    }

    /// Resolve a virtual handle to its allocation ID, returning `None` for native
    /// handles and `INVALID_HANDLE` for stale tagged handles missing from the registry.
    pub(crate) fn resolve_virtual_handle(&self, handle: u64) -> Result<Option<AllocationId>> {
        VirtualAllocationHandle::from_raw(handle)
            .map(|handle| handle.id(self))
            .transpose()
    }

    pub(crate) fn invalidate_malloc_layouts(&mut self) {
        for slot in self.malloc_layouts.values_mut() {
            *slot = None;
        }
    }

    pub(crate) fn mappings_in_range(
        &self,
        address: u64,
        size: usize,
    ) -> impl Iterator<Item = &Mapping> {
        let end = address.saturating_add(size as u64);
        let preceding = (size > 0)
            .then(|| {
                self.mappings
                    .range(..address)
                    .next_back()
                    .map(|(_, mapping)| mapping)
                    .filter(|mapping| mapping.address.saturating_add(mapping.size as u64) > address)
            })
            .flatten();
        let from_address = self
            .mappings
            .range(address..)
            .take_while(move |(start, _)| **start < end)
            .map(|(_, mapping)| mapping);
        preceding.into_iter().chain(from_address)
    }

    /// Remove a mapping after CUDA unmaps it, before checking whether its backing can
    /// be released.
    pub(crate) fn remove_mapping(&mut self, address: u64) -> AllocationId {
        let mapping = self.mappings.remove(&address).unwrap();
        self.memblocks
            .get_mut(&mapping.id)
            .unwrap()
            .refcounts_mut()
            .mappings -= 1;
        mapping.id
    }

    /// Release a unicast driver handle after the last virtual handle and multicast
    /// binding are removed. Remove the memblock when no virtual handles, mappings, or
    /// multicast bindings refer to it.
    pub(crate) fn release_unused_memblock(&mut self, id: AllocationId) -> Result<()> {
        let memblock = self
            .memblocks
            .get_mut(&id)
            .ok_or(CUDA_ERROR_INVALID_HANDLE)?;
        let handle_live = memblock.refcounts().handle_entries != 0;
        let mapped = memblock.refcounts().mappings != 0;
        let multicast_bound = memblock.refcounts().multicast_bindings != 0;
        let mut released_members = Vec::new();
        match memblock {
            Memblock::Unicast(allocation) => {
                // Unicast mappings retain the backing in CUDA after the last handle is
                // released, while unmapped multicast-bound allocations still need a
                // driver handle for carrier save and multicast rebind.
                if !handle_live
                    && !multicast_bound
                    && let Some(driver) = allocation.driver
                {
                    unsafe { crate::driver::cuMemRelease(driver) }?;
                    allocation.driver = None;
                }
                if handle_live || mapped || multicast_bound {
                    return Ok(());
                }
                if let Ok(cache) = export_cache() {
                    cache.remove(&id)?;
                }
            }
            Memblock::Multicast(object) => {
                if handle_live || mapped {
                    return Ok(());
                }
                if let Ok(cache) = export_cache() {
                    cache.remove(&id)?;
                }
                if let Some(driver) = object.driver {
                    unsafe { crate::driver::cuMemRelease(driver) }?;
                }
                released_members.extend(
                    object
                        .bindings
                        .iter()
                        .filter_map(multicast::Binding::tracked_member_id),
                );
            }
        }
        self.memblocks.remove(&id);
        for member_id in released_members {
            if let Some(allocation) = self
                .memblocks
                .get_mut(&member_id)
                .and_then(Memblock::unicast_mut)
            {
                allocation.refcounts.multicast_bindings =
                    allocation.refcounts.multicast_bindings.saturating_sub(1);
                self.release_unused_memblock(member_id)?;
            }
        }
        Ok(())
    }
}

pub(crate) fn random<const N: usize>() -> Result<[u8; N]> {
    let mut bytes = [0; N];
    getrandom::fill(&mut bytes)
        .map_err(|error| Error::io("generate allocation identity", std::io::Error::other(error)))?;
    Ok(bytes)
}
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn identities_require_an_active_registry() {
        let mut state = ProcessState::new(41);
        assert_eq!(state.new_reference().unwrap().creator_pid, 41);
        state.phase = Phase::UnicastPrepared;
        assert!(matches!(
            state.new_reference(),
            Err(Error::Cuda(CUDA_ERROR_NOT_READY))
        ));
    }

    #[test]
    fn tagged_handles_resolve_or_reject_stale() {
        let mut state = ProcessState::new(41);
        let id = [7; 16];
        let handle = state.mint_virtual_allocation_handle(id).unwrap();
        assert_eq!(state.resolve_virtual_handle(handle).unwrap(), Some(id));
        assert_eq!(
            VirtualAllocationHandle::from_raw(handle)
                .unwrap()
                .id(&state)
                .unwrap(),
            id
        );
        assert_eq!(state.resolve_virtual_handle(0x1000).unwrap(), None);
        assert!(matches!(
            state.resolve_virtual_handle(VirtualAllocationHandle::TAG | 99),
            Err(Error::Cuda(CUDA_ERROR_INVALID_HANDLE))
        ));
        assert_eq!(
            VirtualAllocationHandle::from_driver(0x1000).unwrap(),
            0x1000
        );
        assert!(matches!(
            VirtualAllocationHandle::from_driver(VirtualAllocationHandle::TAG),
            Err(Error::Cuda(CUDA_ERROR_INVALID_HANDLE))
        ));
    }

    #[test]
    fn mappings_in_range_includes_containing_mapping_and_subsequent_mappings() {
        let mut state = ProcessState::new(41);
        let id_a = [1; 16];
        let id_b = [2; 16];
        let h_a =
            VirtualAllocationHandle::from_raw(state.mint_virtual_allocation_handle(id_a).unwrap())
                .unwrap();
        let h_b =
            VirtualAllocationHandle::from_raw(state.mint_virtual_allocation_handle(id_b).unwrap())
                .unwrap();
        state.mappings.insert(
            0x1000,
            Mapping {
                id: id_a,
                handle: h_a,
                address: 0x1000,
                size: 0x2000,
                offset: 0,
                access: Vec::new(),
                flags: 0,
            },
        );
        state.mappings.insert(
            0x3000,
            Mapping {
                id: id_b,
                handle: h_b,
                address: 0x3000,
                size: 0x1000,
                offset: 0,
                access: Vec::new(),
                flags: 0,
            },
        );
        // Sub-range starting inside 0x1000..0x3000 must still match the containing mapping.
        let sub: Vec<_> = state
            .mappings_in_range(0x2000, 0x1000)
            .map(|m| m.address)
            .collect();
        assert_eq!(sub, vec![0x1000]);
        // Range spanning from inside 0x1000..0x3000 into 0x3000..0x4000 yields both once.
        let both: Vec<_> = state
            .mappings_in_range(0x2000, 0x2000)
            .map(|m| m.address)
            .collect();
        assert_eq!(both, vec![0x1000, 0x3000]);
        assert_eq!(state.mappings_in_range(0x2000, 0).count(), 0);
    }

    #[test]
    fn multicast_binding_retains_unmapped_unicast_memblock_until_unbound() {
        let mut state = ProcessState::new(41);
        let id = [9; 16];
        let handle = state
            .adopt_unicast(Allocation {
                reference: AllocationReference {
                    creator_pid: 41,
                    id,
                },
                refcounts: Default::default(),
                driver: None,
                size: 4096,
                properties: unsafe { std::mem::zeroed() },
                shared: true,
                promoted_for_carrier: false,
                peer_access_granted: false,
                home_device: Some(0),
                context: 0,
            })
            .unwrap();
        state
            .memblocks
            .get_mut(&id)
            .unwrap()
            .unicast_mut()
            .unwrap()
            .refcounts
            .multicast_bindings = 1;
        state
            .release_virtual_handle(VirtualAllocationHandle::from_raw(handle).unwrap())
            .unwrap();
        assert!(state.memblocks.contains_key(&id));
        state
            .memblocks
            .get_mut(&id)
            .unwrap()
            .unicast_mut()
            .unwrap()
            .refcounts
            .multicast_bindings = 0;
        state.release_unused_memblock(id).unwrap();
        assert!(!state.memblocks.contains_key(&id));
    }
}
