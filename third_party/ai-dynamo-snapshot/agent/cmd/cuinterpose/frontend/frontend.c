// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES.
// Modifications Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

// A glibc symbol resolver with CUDA state managed by the Rust core.
#define _GNU_SOURCE
#include "core_abi.h"
#include <dlfcn.h>
#include <errno.h>
#include <link.h>
#include <stdarg.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <sys/syscall.h>
#include <unistd.h>

// dlsym must reach glibc's dlsym through a tail call so that glibc sees the
// application's return address. musttail (GCC 15+, clang 13+) guarantees the
// tail call at every optimization level.
#if !__has_attribute(musttail)
#error "dlsym requires musttail: build the frontend with GCC 15+ or clang 13+"
#endif

#define API __attribute__((visibility("default")))
static const char GLIBC_DLSYM_VERSION[] = "GLIBC_2.34";
static const char CUDA_DRIVER_SONAME[] = "libcuda.so.1";
static const char *const CUDA_RUNTIME_SONAMES[] = {
    "libcudart.so.13",
    "libcudart.so.12",
    "libcudart.so.11.0",
    "libcudart.so",
};
static const char CUDA_RUNTIME_PREFIX[] = "cuda";
static const char BACKEND_LIBRARY[] = "$ORIGIN/libcuinterpose_core.so";
static const char BACKEND_INIT_SYMBOL[] = "cuinterpose_core_init";
// Library names without version suffixes. Index + 1 is the library family.
static const char *const CUDA_LIBRARY_NAMES[] = {"libcuda.so", "libcudart.so"};
#define LENGTH(array) (sizeof(array) / sizeof((array)[0]))

// cudaError_t and cudaDriverEntryPointQueryResult values returned by the runtime
// wrappers. The frontend build includes only the driver API header.
enum {
    cudaSuccess = 0,
    cudaErrorInitializationError = 3,
    cudaDriverEntryPointSuccess = 0,
    cudaDriverEntryPointSymbolNotFound = 1,
};

// The backend implements these memory and context entry points.
#define MEMORY_API(X) \
    X(cuCtxEnablePeerAccess, (CUcontext peer, unsigned flags), (peer, flags)) \
    X(cuCtxDisablePeerAccess, (CUcontext peer), (peer)) \
    X(cuCtxDestroy, (CUcontext context), (context)) \
    X(cuCtxDestroy_v2, (CUcontext context), (context)) \
    X(cuDevicePrimaryCtxRelease, (CUdevice device), (device)) \
    X(cuDevicePrimaryCtxRelease_v2, (CUdevice device), (device)) \
    X(cuDevicePrimaryCtxReset, (CUdevice device), (device)) \
    X(cuDevicePrimaryCtxReset_v2, (CUdevice device), (device)) \
    X(cuMemAlloc_v2, (CUdeviceptr *out, size_t size), (out, size)) \
    X(cuMemFree_v2, (CUdeviceptr address), (address)) \
    X(cuMemGetAddressRange_v2, (CUdeviceptr *base, size_t *size, CUdeviceptr address), (base, size, address)) \
    X(cuPointerGetAttribute, (void *data, CUpointer_attribute attribute, CUdeviceptr ptr), (data, attribute, ptr)) \
    X(cuIpcGetMemHandle, (CUipcMemHandle *out, CUdeviceptr address), (out, address)) \
    X(cuIpcOpenMemHandle, (CUdeviceptr *out, CUipcMemHandle handle, unsigned flags), (out, handle, flags)) \
    X(cuIpcOpenMemHandle_v2, (CUdeviceptr *out, CUipcMemHandle handle, unsigned flags), (out, handle, flags)) \
    X(cuIpcCloseMemHandle, (CUdeviceptr address), (address)) \
    X(cuMemCreate, (CUmemGenericAllocationHandle *out, size_t size, const CUmemAllocationProp *prop, unsigned long long flags), (out, size, prop, flags)) \
    X(cuMemRelease, (CUmemGenericAllocationHandle handle), (handle)) \
    X(cuMemRetainAllocationHandle, (CUmemGenericAllocationHandle *out, void *address), (out, address)) \
    X(cuMemMap, (CUdeviceptr address, size_t size, size_t offset, CUmemGenericAllocationHandle handle, unsigned long long flags), (address, size, offset, handle, flags)) \
    X(cuMemUnmap, (CUdeviceptr address, size_t size), (address, size)) \
    X(cuMemSetAccess, (CUdeviceptr address, size_t size, const CUmemAccessDesc *access, size_t count), (address, size, access, count)) \
    X(cuMemExportToShareableHandle, (void *out, CUmemGenericAllocationHandle handle, CUmemAllocationHandleType kind, unsigned long long flags), (out, handle, kind, flags)) \
    X(cuMemImportFromShareableHandle, (CUmemGenericAllocationHandle *out, void *fd, CUmemAllocationHandleType kind), (out, fd, kind)) \
    X(cuMemGetAllocationPropertiesFromHandle, (CUmemAllocationProp *out, CUmemGenericAllocationHandle handle), (out, handle)) \
    X(cuMulticastCreate, (CUmemGenericAllocationHandle *out, const CUmulticastObjectProp *prop), (out, prop)) \
    X(cuMulticastAddDevice, (CUmemGenericAllocationHandle handle, CUdevice device), (handle, device)) \
    X(cuMulticastBindMem, (CUmemGenericAllocationHandle handle, size_t offset, CUmemGenericAllocationHandle member, size_t member_offset, size_t size, unsigned long long flags), (handle, offset, member, member_offset, size, flags)) \
    X(cuMulticastBindMem_v2, (CUmemGenericAllocationHandle handle, CUdevice device, size_t offset, CUmemGenericAllocationHandle member, size_t member_offset, size_t size, unsigned long long flags), (handle, device, offset, member, member_offset, size, flags)) \
    X(cuMulticastBindAddr, (CUmemGenericAllocationHandle handle, size_t offset, CUdeviceptr address, size_t size, unsigned long long flags), (handle, offset, address, size, flags)) \
    X(cuMulticastBindAddr_v2, (CUmemGenericAllocationHandle handle, CUdevice device, size_t offset, CUdeviceptr address, size_t size, unsigned long long flags), (handle, device, offset, address, size, flags)) \
    X(cuMulticastUnbind, (CUmemGenericAllocationHandle handle, CUdevice device, size_t offset, size_t size), (handle, device, offset, size))

#define GRAPH_INSTANTIATE_API(X) \
    X(cuGraphInstantiate, (CUgraphExec *phGraphExec, CUgraph hGraph, CUgraphNode *phErrorNode, char *logBuffer, size_t bufferSize), (phGraphExec, hGraph, phErrorNode, logBuffer, bufferSize)) \
    X(cuGraphInstantiate_v2, (CUgraphExec *phGraphExec, CUgraph hGraph, CUgraphNode *phErrorNode, char *logBuffer, size_t bufferSize), (phGraphExec, hGraph, phErrorNode, logBuffer, bufferSize)) \
    X(cuGraphInstantiateWithFlags, (CUgraphExec *phGraphExec, CUgraph hGraph, unsigned long long flags), (phGraphExec, hGraph, flags)) \
    X(cuGraphInstantiateWithParams, (CUgraphExec *phGraphExec, CUgraph hGraph, CUDA_GRAPH_INSTANTIATE_PARAMS *instantiateParams), (phGraphExec, hGraph, instantiateParams)) \
    X(cuGraphInstantiateWithParams_ptsz, (CUgraphExec *phGraphExec, CUgraph hGraph, CUDA_GRAPH_INSTANTIATE_PARAMS *instantiateParams), (phGraphExec, hGraph, instantiateParams))


typedef void *(*DlsymFunction)(void *, const char *);
typedef int (*IoctlFunction)(int, unsigned long, void *);
static _Atomic(DlsymFunction) real_dlsym;
static _Atomic(DlsymFunction) chained_dlsym;
static _Atomic(IoctlFunction) real_ioctl;
static _Atomic(const struct BackendAbi *) backend_api;
static atomic_bool failed, backend_unavailable;
static _Thread_local bool loading_backend;
static _Thread_local bool in_next_dlsym;

// Remap stale userspace deviceInstance lookups during cross-GPU POSIX VMM handle import.
// When cuda-checkpoint --action restore --device-map migrates a process to different
// physical GPUs on an 8-GPU host, nvidia.ko returns the destination GPU's kernel
// deviceInstance in NV0000_CTRL_CMD_OS_UNIX_GET_EXPORT_OBJECT_INFO (0x00003d08), while
// libcuda.so.1 searches its pre-checkpoint cuInit CUdevice table by source
// deviceInstance to pick hParent for NV0000_CTRL_CMD_OS_UNIX_IMPORT_OBJECT_FROM_FD.
enum {
    RM_EXPORT_MAX_INSTANCES = 64,
    RM_EXPORT_OP_RESET = 0,
    RM_EXPORT_OP_SET_ACTIVE = 1,
    RM_EXPORT_OP_SET_MAPPING = 2,
    RM_EXPORT_OP_BEGIN_CAPTURE = 3,
    RM_EXPORT_OP_END_CAPTURE = 4,
    NV0000_CTRL_CMD_OS_UNIX_GET_EXPORT_OBJECT_INFO = 0x00003d08u,
};
#define NV_ESC_RM_CONTROL_CMD 0xc020462au

struct NvOs54Parameters {
    uint32_t hClient;
    uint32_t hObject;
    uint32_t cmd;
    uint32_t flags;
    uint64_t params;
    uint32_t paramsSize;
    uint32_t status;
};
_Static_assert(sizeof(struct NvOs54Parameters) == 32, "NVOS54_PARAMETERS layout");

// Zero means unmapped; non-zero stores (src_device_instance + 1) so BSS zero-init
// requires no DSO constructor.
static atomic_uint rm_export_inst_plus1[RM_EXPORT_MAX_INSTANCES];
static atomic_bool rm_export_active;
static atomic_size_t rm_export_capture_threads;
static _Thread_local bool tl_rm_export_capturing;
static _Thread_local uint32_t tl_rm_export_last_inst = UINT32_MAX;

static uint32_t rm_export_control(uint32_t op, uint32_t arg0, uint32_t arg1) {
    switch (op) {
    case RM_EXPORT_OP_RESET:
        atomic_store_explicit(&rm_export_active, false, memory_order_release);
        for (size_t i = 0; i < RM_EXPORT_MAX_INSTANCES; ++i)
            atomic_store_explicit(&rm_export_inst_plus1[i], 0u, memory_order_relaxed);
        return 0u;
    case RM_EXPORT_OP_SET_ACTIVE:
        atomic_store_explicit(&rm_export_active, arg0 != 0u, memory_order_release);
        return 0u;
    case RM_EXPORT_OP_SET_MAPPING:
        if (arg0 >= RM_EXPORT_MAX_INSTANCES || arg1 >= RM_EXPORT_MAX_INSTANCES)
            return UINT32_MAX;
        atomic_store_explicit(&rm_export_inst_plus1[arg0], arg1 + 1u, memory_order_relaxed);
        return 0u;
    case RM_EXPORT_OP_BEGIN_CAPTURE:
        tl_rm_export_last_inst = UINT32_MAX;
        if (!tl_rm_export_capturing) {
            tl_rm_export_capturing = true;
            atomic_fetch_add_explicit(&rm_export_capture_threads, 1u, memory_order_acq_rel);
        }
        return 0u;
    case RM_EXPORT_OP_END_CAPTURE: {
        uint32_t captured = tl_rm_export_last_inst;
        tl_rm_export_last_inst = UINT32_MAX;
        if (tl_rm_export_capturing) {
            tl_rm_export_capturing = false;
            atomic_fetch_sub_explicit(&rm_export_capture_threads, 1u, memory_order_acq_rel);
        }
        return captured;
    }
    default:
        return UINT32_MAX;
    }
}

// Published nodes and their dlopen references remain valid until exit, so readers need
// no lock even after a fork with no active updates. Loader calls stay outside shim
// mutexes.
struct CudaLibrary {
    void *handle;
    struct CudaLibrary *next;
};
static _Atomic(struct CudaLibrary *) cuda_libraries;

// Waiting for another thread's first lookup of glibc's dlsym can deadlock because
// dlvsym needs the loader lock that dlopen holds during constructors. First-use lookups
// therefore run independently.
static DlsymFunction glibc_dlsym(void) {
    DlsymFunction function = atomic_load(&real_dlsym);
    if (!function) {
        function = (DlsymFunction)dlvsym(RTLD_NEXT, "dlsym", GLIBC_DLSYM_VERSION);
        atomic_store(&real_dlsym, function);
    }
    return function;
}

// Resolve the next dlsym in LD_PRELOAD order, including unversioned interposers
// that dlvsym with an explicit GLIBC version skips. Used only for out-of-scope
// explicit-handle lookups so internal lookups and RTLD_DEFAULT/RTLD_NEXT stay on glibc.
static DlsymFunction next_dlsym(void) {
    DlsymFunction function = atomic_load(&chained_dlsym);
    if (!function) {
        DlsymFunction raw = glibc_dlsym();
        if (!raw)
            return NULL;
        function = (DlsymFunction)raw(RTLD_NEXT, "dlsym");
        if (!function) {
            (void)dlerror();
            function = raw;
        } else if (function == (DlsymFunction)dlsym) {
            function = raw;
        }
        atomic_store(&chained_dlsym, function);
    }
    return function;
}

static void *lookup(void *handle, const char *name) {
    DlsymFunction function = glibc_dlsym();
    return function ? function(handle, name) : NULL;
}

static IoctlFunction glibc_ioctl(void) {
    IoctlFunction function = atomic_load_explicit(&real_ioctl, memory_order_relaxed);
    if (!function && !loading_backend) {
        function = (IoctlFunction)lookup(RTLD_NEXT, "ioctl");
        if (function)
            atomic_store_explicit(&real_ioctl, function, memory_order_relaxed);
    }
    return function;
}

API int ioctl(int fd, unsigned long request, ...);
API int ioctl(int fd, unsigned long request, ...) {
    int saved_errno = errno;
    va_list ap;
    va_start(ap, request);
    void *arg = va_arg(ap, void *);
    va_end(ap);

    IoctlFunction function = glibc_ioctl();
    errno = saved_errno;
    int rc = function ? function(fd, request, arg) : (int)syscall(SYS_ioctl, fd, request, arg);
    if (rc != 0)
        return rc;
    if (!arg || (uint32_t)request != NV_ESC_RM_CONTROL_CMD) {
        errno = saved_errno;
        return rc;
    }

    bool active = atomic_load_explicit(&rm_export_active, memory_order_acquire);
    bool capturing = atomic_load_explicit(&rm_export_capture_threads, memory_order_acquire) != 0u;
    if (!active && !capturing) {
        errno = saved_errno;
        return rc;
    }

    struct NvOs54Parameters hdr;
    memcpy(&hdr, arg, sizeof(hdr));
    if (hdr.cmd != NV0000_CTRL_CMD_OS_UNIX_GET_EXPORT_OBJECT_INFO ||
        hdr.status != 0u || hdr.params == 0u || hdr.paramsSize < 8u) {
        errno = saved_errno;
        return rc;
    }

    uint32_t words[2];
    memcpy(words, (const void *)(uintptr_t)hdr.params, sizeof(words));
    if ((int32_t)words[0] < 0) {
        errno = saved_errno;
        return rc;
    }

    uint32_t orig_inst = words[1];
    if (tl_rm_export_capturing)
        tl_rm_export_last_inst = orig_inst;
    if (active && orig_inst < RM_EXPORT_MAX_INSTANCES) {
        uint32_t entry = atomic_load_explicit(&rm_export_inst_plus1[orig_inst], memory_order_relaxed);
        if (entry != 0u) {
            uint32_t mapped = entry - 1u;
            if (mapped != orig_inst)
                memcpy((char *)(uintptr_t)hdr.params + sizeof(uint32_t), &mapped, sizeof(mapped));
        }
    }
    errno = saved_errno;
    return rc;
}

static int cuda_library_family(const char *path) {
    const char *base = strrchr(path, '/');
    base = base ? base + 1 : path;
    for (unsigned i = 0; i < LENGTH(CUDA_LIBRARY_NAMES); ++i) {
        size_t length = strlen(CUDA_LIBRARY_NAMES[i]);
        if (strncmp(base, CUDA_LIBRARY_NAMES[i], length) != 0)
            continue;
        const char *suffix = base + length;
        while (*suffix == '.') {
            ++suffix;
            if (*suffix < '0' || *suffix > '9')
                return 0;
            while (*suffix >= '0' && *suffix <= '9')
                ++suffix;
        }
        if (!*suffix)
            return (int)i + 1;
    }
    return 0;
}

// Accept only addresses from libcuda or libcudart in the base loader namespace.
// Keep that CUDA library open so an application dlclose cannot invalidate a
// function pointer cached by the frontend or Rust backend.
enum CudaRetention { CUDA_OUT_OF_SCOPE, CUDA_RETAINED, CUDA_UNAVAILABLE };

static enum CudaRetention retain_cuda_library(void *selected, void *address) {
    Dl_info info;
    struct link_map *provider = NULL;
    if (!address || !dladdr1(address, &info, (void **)&provider, RTLD_DL_LINKMAP) || !provider)
        return CUDA_OUT_OF_SCOPE;
    int family = cuda_library_family(info.dli_fname);
    if (!family)
        return CUDA_OUT_OF_SCOPE;
    if (selected != RTLD_DEFAULT && selected != RTLD_NEXT) {
        struct link_map *map = NULL;
        Lmid_t namespace;
        if (dlinfo(selected, RTLD_DI_LINKMAP, &map) != 0 || !map ||
            dlinfo(selected, RTLD_DI_LMID, &namespace) != 0 || namespace != LM_ID_BASE ||
            cuda_library_family(map->l_name) != family)
            return CUDA_OUT_OF_SCOPE;
    }
    void *handle = dlopen(info.dli_fname, RTLD_LAZY | RTLD_NOLOAD);
    if (!handle) {
        atomic_store(&failed, true);
        return CUDA_UNAVAILABLE;
    }
    // Compare loaded objects, not addresses. dli_fbase is where the mapping starts,
    // while l_addr is the load bias. They differ when the first segment's address is
    // nonzero, as in recent aarch64 libcuda builds.
    struct link_map *map = NULL;
    if (dlinfo(handle, RTLD_DI_LINKMAP, &map) != 0 || map != provider) {
        dlclose(handle);
        return CUDA_OUT_OF_SCOPE;
    }
    if (atomic_load(&failed)) {
        dlclose(handle);
        return CUDA_UNAVAILABLE;
    }
    struct CudaLibrary *head = atomic_load(&cuda_libraries);
    for (struct CudaLibrary *node = head; node; node = node->next) {
        if (node->handle == handle) {
            dlclose(handle);
            return CUDA_RETAINED;
        }
    }
    struct CudaLibrary *node = malloc(sizeof(*node));
    if (!node) {
        dlclose(handle);
        atomic_store(&failed, true);
        return CUDA_UNAVAILABLE;
    }
    node->handle = handle;
    do {
        node->next = head;
    } while (!atomic_compare_exchange_weak(&cuda_libraries, &head, node));
    return CUDA_RETAINED;
}

static void *resolve(const char *name) {
    if (strcmp(name, "__cuinterpose_rm_export_control") == 0)
        return (void *)rm_export_control;
    if (atomic_load(&failed))
        return NULL;
    void *address = lookup(RTLD_NEXT, name);
    if (!address) {
        for (struct CudaLibrary *node = atomic_load(&cuda_libraries); node; node = node->next) {
            address = lookup(node->handle, name);
            if (address)
                break;
        }
    }
    if (address) {
        retain_cuda_library(RTLD_DEFAULT, address);
        return atomic_load(&failed) ? NULL : address;
    }
    // The runtime can load CUDA through internal calls that bypass our dlsym.
    // Probe already-loaded runtimes with RTLD_NOLOAD so a CUDA 12 process never loads
    // a second libcudart version.
    bool runtime = strncmp(name, CUDA_RUNTIME_PREFIX, sizeof(CUDA_RUNTIME_PREFIX) - 1) == 0;
    if (runtime) {
        for (size_t i = 0; i < LENGTH(CUDA_RUNTIME_SONAMES); ++i) {
            void *handle = dlopen(CUDA_RUNTIME_SONAMES[i], RTLD_LAZY | RTLD_NOLOAD);
            if (!handle)
                continue;
            address = lookup(handle, name);
            if (retain_cuda_library(handle, address) != CUDA_RETAINED)
                address = NULL;
            dlclose(handle);
            if (address)
                return address;
        }
        return NULL;
    }
    void *handle = dlopen(CUDA_DRIVER_SONAME, RTLD_LAZY | RTLD_LOCAL);
    if (!handle)
        return NULL;
    address = lookup(handle, name);
    if (retain_cuda_library(handle, address) != CUDA_RETAINED)
        address = NULL;
    dlclose(handle);
    return address;
}

static const struct BackendAbi *load_backend(void **reference) {
    // The dynamic linker expands $ORIGIN to this library's load-time directory, so
    // backend lookup still works after chdir.
    void *library = dlopen(BACKEND_LIBRARY, RTLD_LAZY | RTLD_LOCAL);
    if (!library)
        return NULL;
    CUresult (*initialize)(const struct FrontendAbi *, const struct BackendAbi **) =
        lookup(library, BACKEND_INIT_SYMBOL);
    if (!initialize) {
        dlclose(library);
        return NULL;
    }
    struct FrontendAbi frontend = {ABI_VERSION, sizeof(frontend), resolve};
    const struct BackendAbi *api = NULL;
    // The handshake can run from a loader constructor, so it only registers the
    // frontend and returns an immutable table. It must not call the loader or start
    // runtime workers.
    if (initialize(&frontend, &api) != CUDA_SUCCESS || !api ||
        api->version != ABI_VERSION || api->size != sizeof(*api))
        // An incompatible backend may have started workers during the handshake, so
        // even a rejected library must remain loaded.
        return NULL;
    *reference = library;
    return api;
}

static const struct BackendAbi *backend(void) {
    if (atomic_load(&failed))
        return NULL;
    const struct BackendAbi *api = atomic_load(&backend_api);
    if (api)
        return api;
    if (atomic_load(&backend_unavailable))
        return NULL;
    // Constructor reentry on this thread is rejected until dlopen returns. Other
    // threads can load independently because glibc serializes DSO constructors and
    // repeated ABI registration is safe. No shim lock may be held during dlopen.
    if (loading_backend)
        return NULL;
    loading_backend = true;
    void *reference = NULL;
    api = load_backend(&reference);
    if (api) {
        const struct BackendAbi *expected = NULL;
        // Callbacks and workers need the first published reference until process exit.
        // Other callers can release their extra references because they refer to the
        // same DSO.
        if (!atomic_compare_exchange_strong(&backend_api, &expected, api)) {
            dlclose(reference);
            api = expected;
        }
    } else {
        // If this load fails, use the table another caller has already published.
        api = atomic_load(&backend_api);
        if (!api)
            atomic_store(&backend_unavailable, true);
    }
    loading_backend = false;
    return api;
}

// Checking complete function pointer types against the generated Rust table catches ABI
// mismatches that call compatibility would allow through implicit integer casts.
// Only cuInit() loads libcuinterpose_core.so so processes that preload the frontend and
// query driver entry points (for example Python import torch or NVML discovery) without
// initializing CUDA never map libcuinterpose_core.so without a control socket.
#define WRAPPER(name, parameters, arguments) \
    API CUresult name parameters { \
        const struct BackendAbi *api = atomic_load(&backend_api); \
        return api ? api->name arguments : CUDA_ERROR_NOT_INITIALIZED; \
    } \
    _Static_assert(__builtin_types_compatible_p(__typeof__(&name), __typeof__(((struct BackendAbi *)0)->name)), \
                   #name " callback signature");
MEMORY_API(WRAPPER)
#undef WRAPPER

static bool is_optional_driver_hook(const char *name) {
    return name && (strcmp(name, "cuDeviceGetAttribute") == 0 ||
                    strncmp(name, "cuGraphInstantiate", 18) == 0);
}

static void *resolve_passthrough(const char *name) {
    void *address = lookup(RTLD_NEXT, name);
    if (!address) {
        for (struct CudaLibrary *node = atomic_load(&cuda_libraries); node; node = node->next) {
            address = lookup(node->handle, name);
            if (address)
                break;
        }
    }
    if (address)
        return address;
    void *handle = dlopen(CUDA_DRIVER_SONAME, RTLD_LAZY | RTLD_NOLOAD | RTLD_NODELETE);
    if (!handle)
        handle = dlopen(CUDA_DRIVER_SONAME, RTLD_LAZY | RTLD_LOCAL | RTLD_NODELETE);
    if (!handle)
        return NULL;
    address = lookup(handle, name);
    dlclose(handle);
    return address;
}

API CUresult cuDeviceGetAttribute(int *out, CUdevice_attribute attribute, CUdevice device);
API CUresult cuDeviceGetAttribute(int *out, CUdevice_attribute attribute, CUdevice device) {
    const struct BackendAbi *api = atomic_load(&backend_api);
    if (api)
        return api->cuDeviceGetAttribute(out, attribute, device);
    CUresult (*function)(int *, CUdevice_attribute, CUdevice) = resolve("cuDeviceGetAttribute");
    if (!function)
        function = resolve_passthrough("cuDeviceGetAttribute");
    return function ? function(out, attribute, device) : CUDA_ERROR_NOT_INITIALIZED;
}
_Static_assert(
    __builtin_types_compatible_p(__typeof__(&cuDeviceGetAttribute),
                                 __typeof__(((struct BackendAbi *)0)->cuDeviceGetAttribute)),
    "cuDeviceGetAttribute callback signature");

#define GRAPH_WRAPPER(name, parameters, arguments) \
    API CUresult name parameters; \
    API CUresult name parameters { \
        CUresult (*function) parameters = resolve(#name); \
        if (!function) \
            function = resolve_passthrough(#name); \
        if (!function) \
            return CUDA_ERROR_NOT_INITIALIZED; \
        const struct BackendAbi *api = atomic_load(&backend_api); \
        if (api) \
            api->notify_cuda_graph_instantiated(); \
        return function arguments; \
    }
GRAPH_INSTANTIATE_API(GRAPH_WRAPPER)
#undef GRAPH_WRAPPER

API CUresult cuInit(unsigned flags);
API CUresult cuGetProcAddress(const char *, void **, int, cuuint64_t);
API CUresult cuGetProcAddress_v2(const char *, void **, int, cuuint64_t,
                                CUdriverProcAddressQueryResult *);
API CUresult cuGetProcAddress_v2_ptsz(const char *, void **, int, cuuint64_t,
                                     CUdriverProcAddressQueryResult *);
API int cudaGetDriverEntryPoint(const char *, void **, uint64_t, int *);
API int cudaGetDriverEntryPoint_ptsz(const char *, void **, uint64_t, int *);
API int cudaGetDriverEntryPointByVersion(const char *, void **, unsigned, uint64_t, int *);
API int cudaGetDriverEntryPointByVersion_ptsz(const char *, void **, unsigned, uint64_t, int *);

static void *replacement(const char *name) {
#define ENTRY(function) if (strcmp(name, #function) == 0) return (void *)function;
#define MEMORY_ENTRY(function, parameters, arguments) ENTRY(function)
    ENTRY(cuDeviceGetAttribute)
    MEMORY_API(MEMORY_ENTRY)
    GRAPH_INSTANTIATE_API(MEMORY_ENTRY)
#undef MEMORY_ENTRY
    ENTRY(cuInit)
    ENTRY(cuGetProcAddress)
    ENTRY(cuGetProcAddress_v2)
    ENTRY(cuGetProcAddress_v2_ptsz)
    ENTRY(cudaGetDriverEntryPoint)
    ENTRY(cudaGetDriverEntryPoint_ptsz)
    ENTRY(cudaGetDriverEntryPointByVersion)
    ENTRY(cudaGetDriverEntryPointByVersion_ptsz)
#undef ENTRY
    return NULL;
}

static bool is_base_cuda_handle(void *handle) {
    struct link_map *map = NULL;
    Lmid_t namespace;
    if (dlinfo(handle, RTLD_DI_LINKMAP, &map) != 0) {
        (void)dlerror();
        return false;
    }
    if (!map || !map->l_name)
        return false;
    if (dlinfo(handle, RTLD_DI_LMID, &namespace) != 0) {
        (void)dlerror();
        return false;
    }
    return namespace == LM_ID_BASE && cuda_library_family(map->l_name) != 0;
}

// An explicit handle's search scope does not depend on the caller, so the frontend can
// perform the lookup and substitute a wrapper itself.
static void *dlsym_handle(void *handle, const char *name) {
    // Restrict downstream chaining to nccl* symbols so every other lookup stays on the
    // unmodified single-lookup base path. For non-CUDA handles, invoke the downstream
    // interposer once directly to preserve NULL/dlerror() and single IFUNC resolution.
    bool is_nccl = name && strncmp(name, "nccl", 4) == 0;
    if (is_nccl && !in_next_dlsym) {
        DlsymFunction raw = glibc_dlsym();
        DlsymFunction next = next_dlsym();
        if (next && next != raw && !is_base_cuda_handle(handle)) {
            in_next_dlsym = true;
            void *chained = next(handle, name);
            in_next_dlsym = false;
            return chained;
        }
    }
    void *address = lookup(handle, name);
    enum CudaRetention retained = retain_cuda_library(handle, address);
    // A shim failure must not affect lookups outside the supported CUDA libraries.
    // For a base-namespace CUDA handle exposing an out-of-scope nccl* symbol, chain
    // non-NULL results while returning NULL directly so dlerror() stays intact.
    if (retained == CUDA_OUT_OF_SCOPE) {
        if (is_nccl && address && !in_next_dlsym) {
            DlsymFunction raw = glibc_dlsym();
            DlsymFunction next = next_dlsym();
            if (next && next != raw) {
                in_next_dlsym = true;
                void *chained = next(handle, name);
                in_next_dlsym = false;
                return chained;
            }
        }
        return address;
    }
    if (retained == CUDA_UNAVAILABLE || atomic_load(&failed))
        return is_optional_driver_hook(name) ? address : NULL;
    if (is_optional_driver_hook(name) && atomic_load(&backend_unavailable))
        return address;
    void *wrapper = replacement(name);
    return wrapper ? wrapper : address;
}

// glibc selects the RTLD_DEFAULT and RTLD_NEXT search scope from the caller's return
// address, which these tail calls preserve. Both results remain unchanged, and
// RTLD_DEFAULT already finds the preloaded wrappers.
API void *dlsym(void *handle, const char *name) {
    if (handle != RTLD_DEFAULT && handle != RTLD_NEXT)
        return dlsym_handle(handle, name);
    DlsymFunction function = glibc_dlsym();
    if (!function)
        return NULL;
    __attribute__((musttail)) return function(handle, name);
}

// A procedure query can return a newer entry point, including a context API's _v2
// variant. Old memory names such as cuMemAlloc have no separate wrapper, so dlsym must
// keep returning their original 32-bit ABI.
static const struct {
    const char *requested, *returned;
} QUERY_ALIASES[] = {
    {"cuCtxDestroy", "cuCtxDestroy_v2"},
    {"cuDevicePrimaryCtxRelease", "cuDevicePrimaryCtxRelease_v2"},
    {"cuDevicePrimaryCtxReset", "cuDevicePrimaryCtxReset_v2"},
    {"cuMemAlloc", "cuMemAlloc_v2"},
    {"cuMemFree", "cuMemFree_v2"},
    {"cuMemGetAddressRange", "cuMemGetAddressRange_v2"},
    {"cuIpcOpenMemHandle", "cuIpcOpenMemHandle_v2"},
    {"cuGetProcAddress", "cuGetProcAddress_v2"},
    {"cuGetProcAddress", "cuGetProcAddress_v2_ptsz"},
    {"cuGetProcAddress_v2", "cuGetProcAddress_v2_ptsz"},
    {"cuMulticastBindMem", "cuMulticastBindMem_v2"},
    {"cuMulticastBindAddr", "cuMulticastBindAddr_v2"},
    {"cuGraphInstantiate", "cuGraphInstantiate_v2"},
    {"cuGraphInstantiate", "cuGraphInstantiateWithFlags"},
    {"cuGraphInstantiate", "cuGraphInstantiateWithParams"},
    {"cuGraphInstantiate", "cuGraphInstantiateWithParams_ptsz"},
    {"cuGraphInstantiateWithParams", "cuGraphInstantiateWithParams_ptsz"},
};

static bool query_intercepted(const char *name) {
    if (replacement(name) || is_optional_driver_hook(name))
        return true;
    for (size_t i = 0; i < LENGTH(QUERY_ALIASES); ++i)
        if (strcmp(name, QUERY_ALIASES[i].requested) == 0)
            return true;
    return false;
}

static bool same_entry_point(const char *requested, const char *returned) {
    if (strcmp(requested, returned) == 0)
        return true;
    for (size_t i = 0; i < LENGTH(QUERY_ALIASES); ++i)
        if (strcmp(requested, QUERY_ALIASES[i].requested) == 0 &&
            strcmp(returned, QUERY_ALIASES[i].returned) == 0)
            return true;
    return false;
}

// Replace a successful query result with the wrapper for that entry point. Optional
// hooks (cuGraphInstantiate* and cuDeviceGetAttribute) fail open to the real
// NVIDIA driver pointer when backend or wrapper resolution is unavailable, whereas all
// memory, context, VMM, IPC, and multicast hooks remain strictly fail-closed.
static bool finish_query(const char *name, void **output) {
    if (!name || !output || !*output || !query_intercepted(name))
        return true;
    bool optional_hook = is_optional_driver_hook(name);
    if (optional_hook && atomic_load(&backend_unavailable))
        return true;
    Dl_info info;
    void *wrapper = NULL;
    if (dladdr(*output, &info) && info.dli_sname && info.dli_saddr == *output &&
        same_entry_point(name, info.dli_sname))
        wrapper = replacement(info.dli_sname);
    if (!wrapper || (*output != wrapper &&
                     retain_cuda_library(RTLD_DEFAULT, *output) != CUDA_RETAINED)) {
        if (optional_hook)
            return true;
        *output = NULL;
        return false;
    }
    *output = wrapper;
    return true;
}

API CUresult cuInit(unsigned flags) {
    CUresult (*function)(unsigned) = resolve("cuInit");
    if (!function)
        return CUDA_ERROR_NOT_INITIALIZED;
    CUresult result = function(flags);
    if (result != CUDA_SUCCESS)
        return result;
    const struct BackendAbi *api = backend();
    return api ? api->ensure_cuinterpose_initialized() : CUDA_ERROR_NOT_INITIALIZED;
}

// A rejected query result uses the API's missing-symbol code so the caller can treat
// the function as unavailable.
API CUresult cuGetProcAddress(const char *name, void **out, int version, cuuint64_t flags) {
    CUresult (*function)(const char *, void **, int, cuuint64_t) = resolve("cuGetProcAddress");
    if (!function)
        return CUDA_ERROR_NOT_INITIALIZED;
    CUresult result = function(name, out, version, flags);
    if (result != CUDA_SUCCESS)
        return result;
    return finish_query(name, out) ? CUDA_SUCCESS : CUDA_ERROR_NOT_FOUND;
}

API CUresult cuGetProcAddress_v2(const char *name, void **out, int version, cuuint64_t flags,
                                CUdriverProcAddressQueryResult *status) {
    CUresult (*function)(const char *, void **, int, cuuint64_t,
                         CUdriverProcAddressQueryResult *) = resolve("cuGetProcAddress_v2");
    if (!function)
        return CUDA_ERROR_NOT_INITIALIZED;
    CUresult result = function(name, out, version, flags, status);
    if (result != CUDA_SUCCESS || (status && *status != CU_GET_PROC_ADDRESS_SUCCESS))
        return result;
    if (!finish_query(name, out) && status)
        *status = CU_GET_PROC_ADDRESS_SYMBOL_NOT_FOUND;
    return CUDA_SUCCESS;
}

API CUresult cuGetProcAddress_v2_ptsz(const char *name, void **out, int version,
                                     cuuint64_t flags,
                                     CUdriverProcAddressQueryResult *status) {
    if (!(flags & 3))
        flags |= 2;
    return cuGetProcAddress_v2(name, out, version, flags, status);
}

static bool runtime_query_supported(void *function) {
    Dl_info info, version_info;
    struct link_map *provider = NULL, *version_provider = NULL;
    if (!dladdr1(function, &info, (void **)&provider, RTLD_DL_LINKMAP) || !provider)
        return false;
    void *library = dlopen(info.dli_fname, RTLD_LAZY | RTLD_NOLOAD);
    if (!library)
        return false;
    int (*get_version)(int *) = lookup(library, "cudaRuntimeGetVersion");
    int version = 0;
    // A handle lookup can find a dependency's symbol, whose version does not identify
    // the runtime that supplied the query function.
    bool supported = get_version &&
        dladdr1((void *)get_version, &version_info, (void **)&version_provider, RTLD_DL_LINKMAP) &&
        version_provider == provider &&
        get_version(&version) == cudaSuccess && version >= 12000;
    dlclose(library);
    return supported;
}

#define RUNTIME_QUERY(function_name, version_parameter, version_argument) \
    API int function_name(const char *name, void **out, version_parameter uint64_t flags, int *status) { \
        int (*function)(const char *, void **, version_parameter uint64_t, int *) = resolve(#function_name); \
        /* CUDA 11 callers have no status argument, so reject the call before accessing it. */ \
        if (!function || !runtime_query_supported((void *)function)) \
            return cudaErrorInitializationError; \
        int result = function(name, out, version_argument flags, status); \
        if (result != cudaSuccess || (status && *status != cudaDriverEntryPointSuccess)) \
            return result; \
        if (!finish_query(name, out) && status) \
            *status = cudaDriverEntryPointSymbolNotFound; \
        return cudaSuccess; \
    }
#define VERSION_PARAMETER unsigned version,
#define VERSION_ARGUMENT version,
RUNTIME_QUERY(cudaGetDriverEntryPoint, , )
RUNTIME_QUERY(cudaGetDriverEntryPoint_ptsz, , )
RUNTIME_QUERY(cudaGetDriverEntryPointByVersion, VERSION_PARAMETER, VERSION_ARGUMENT)
RUNTIME_QUERY(cudaGetDriverEntryPointByVersion_ptsz, VERSION_PARAMETER, VERSION_ARGUMENT)
#undef VERSION_PARAMETER
#undef VERSION_ARGUMENT
#undef RUNTIME_QUERY
