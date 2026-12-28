// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//go:build linux

package cuinterpose_test

import (
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

const stubCoreABIHeader = `/* Minimal CUDA + CuInterpose ABI stub header for hermetic frontend.c tests. */
#pragma once
#include <stddef.h>
#include <stdint.h>

typedef enum cudaError_enum {
    CUDA_SUCCESS = 0,
    CUDA_ERROR_NOT_INITIALIZED = 3,
    CUDA_ERROR_NOT_FOUND = 500,
} CUresult;

typedef enum CUdriverProcAddressQueryResult_enum {
    CU_GET_PROC_ADDRESS_SUCCESS = 0,
    CU_GET_PROC_ADDRESS_SYMBOL_NOT_FOUND = 1,
} CUdriverProcAddressQueryResult;

typedef int CUdevice;
typedef int CUdevice_attribute;
typedef struct CUctx_st *CUcontext;
typedef unsigned long long CUdeviceptr;
typedef uint64_t cuuint64_t;
typedef int CUpointer_attribute;
typedef struct CUipcMemHandle_st { char reserved[64]; } CUipcMemHandle;
typedef unsigned long long CUmemGenericAllocationHandle;
typedef struct CUmemAllocationProp_st { int type; } CUmemAllocationProp;
typedef int CUmemAllocationHandleType;
typedef struct CUmemAccessDesc_st { int flags; } CUmemAccessDesc;
typedef struct CUmulticastObjectProp_st { unsigned int numDevices; } CUmulticastObjectProp;
typedef struct CUgraph_st *CUgraph;
typedef struct CUgraphExec_st *CUgraphExec;
typedef struct CUgraphNode_st *CUgraphNode;
typedef struct CUDA_GRAPH_INSTANTIATE_PARAMS_st { uint64_t flags; } CUDA_GRAPH_INSTANTIATE_PARAMS;

#define ABI_VERSION 1u

typedef void *(*Resolve)(const char *);

struct FrontendAbi {
    uint32_t version;
    uint32_t size;
    Resolve resolve;
};

struct BackendAbi {
    uint32_t version;
    uint32_t size;
    CUresult (*ensure_cuinterpose_initialized)(void);
    void (*notify_cuda_graph_instantiated)(void);
    CUresult (*cuDeviceGetAttribute)(int *, CUdevice_attribute, CUdevice);
    CUresult (*cuCtxEnablePeerAccess)(CUcontext, uint32_t);
    CUresult (*cuCtxDisablePeerAccess)(CUcontext);
    CUresult (*cuCtxDestroy)(CUcontext);
    CUresult (*cuCtxDestroy_v2)(CUcontext);
    CUresult (*cuDevicePrimaryCtxRelease)(CUdevice);
    CUresult (*cuDevicePrimaryCtxRelease_v2)(CUdevice);
    CUresult (*cuDevicePrimaryCtxReset)(CUdevice);
    CUresult (*cuDevicePrimaryCtxReset_v2)(CUdevice);
    CUresult (*cuMemAlloc_v2)(CUdeviceptr *, size_t);
    CUresult (*cuMemFree_v2)(CUdeviceptr);
    CUresult (*cuMemGetAddressRange_v2)(CUdeviceptr *, size_t *, CUdeviceptr);
    CUresult (*cuPointerGetAttribute)(void *, CUpointer_attribute, CUdeviceptr);
    CUresult (*cuIpcGetMemHandle)(CUipcMemHandle *, CUdeviceptr);
    CUresult (*cuIpcOpenMemHandle)(CUdeviceptr *, CUipcMemHandle, uint32_t);
    CUresult (*cuIpcOpenMemHandle_v2)(CUdeviceptr *, CUipcMemHandle, uint32_t);
    CUresult (*cuIpcCloseMemHandle)(CUdeviceptr);
    CUresult (*cuMemCreate)(CUmemGenericAllocationHandle *, size_t, const CUmemAllocationProp *, unsigned long long);
    CUresult (*cuMemRelease)(CUmemGenericAllocationHandle);
    CUresult (*cuMemRetainAllocationHandle)(CUmemGenericAllocationHandle *, void *);
    CUresult (*cuMemMap)(CUdeviceptr, size_t, size_t, CUmemGenericAllocationHandle, unsigned long long);
    CUresult (*cuMemUnmap)(CUdeviceptr, size_t);
    CUresult (*cuMemSetAccess)(CUdeviceptr, size_t, const CUmemAccessDesc *, size_t);
    CUresult (*cuMemExportToShareableHandle)(void *, CUmemGenericAllocationHandle, CUmemAllocationHandleType, unsigned long long);
    CUresult (*cuMemImportFromShareableHandle)(CUmemGenericAllocationHandle *, void *, CUmemAllocationHandleType);
    CUresult (*cuMemGetAllocationPropertiesFromHandle)(CUmemAllocationProp *, CUmemGenericAllocationHandle);
    CUresult (*cuMulticastCreate)(CUmemGenericAllocationHandle *, const CUmulticastObjectProp *);
    CUresult (*cuMulticastAddDevice)(CUmemGenericAllocationHandle, CUdevice);
    CUresult (*cuMulticastBindMem)(CUmemGenericAllocationHandle, size_t, CUmemGenericAllocationHandle, size_t, size_t, unsigned long long);
    CUresult (*cuMulticastBindMem_v2)(CUmemGenericAllocationHandle, CUdevice, size_t, CUmemGenericAllocationHandle, size_t, size_t, unsigned long long);
    CUresult (*cuMulticastBindAddr)(CUmemGenericAllocationHandle, size_t, CUdeviceptr, size_t, unsigned long long);
    CUresult (*cuMulticastBindAddr_v2)(CUmemGenericAllocationHandle, CUdevice, size_t, CUdeviceptr, size_t, unsigned long long);
    CUresult (*cuMulticastUnbind)(CUmemGenericAllocationHandle, CUdevice, size_t, size_t);
};
`

const smallStackThreadProbeSource = `
#define _GNU_SOURCE
#include <dirent.h>
#include <fcntl.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

struct probe_args {
    const char *dir_path;
    const char *file_path;
    int completed;
};

static void *small_stack_worker(void *raw) {
    struct probe_args *args = (struct probe_args *)raw;
    for (int i = 0; i < 1000; ++i) {
        int fd = open(args->file_path, O_RDONLY);
        if (fd < 0) {
            perror("open");
            return (void *)1;
        }
        char buf[16];
        if (read(fd, buf, sizeof(buf)) < 0) {
            close(fd);
            return (void *)2;
        }
        close(fd);

        FILE *fp = fopen(args->file_path, "r");
        if (!fp) {
            perror("fopen");
            return (void *)3;
        }
        if (fgets(buf, sizeof(buf), fp) == NULL) {
            fclose(fp);
            return (void *)4;
        }
        fclose(fp);

        DIR *dp = opendir(args->dir_path);
        if (!dp) {
            perror("opendir");
            return (void *)5;
        }
        struct dirent *ent = readdir(dp);
        if (!ent) {
            closedir(dp);
            return (void *)6;
        }
        closedir(dp);
    }
    args->completed = 1000;
    return NULL;
}

int main(int argc, char *argv[]) {
    if (argc != 3) {
        fprintf(stderr, "usage: %s <dir> <file>\n", argv[0]);
        return 2;
    }

    pthread_attr_t attr;
    if (pthread_attr_init(&attr) != 0) {
        perror("pthread_attr_init");
        return 3;
    }
    if (pthread_attr_setstacksize(&attr, 65536) != 0) {
        perror("pthread_attr_setstacksize");
        pthread_attr_destroy(&attr);
        return 4;
    }

    struct probe_args args = {
        .dir_path = argv[1],
        .file_path = argv[2],
        .completed = 0,
    };

    pthread_t th;
    int rc = pthread_create(&th, &attr, small_stack_worker, &args);
    pthread_attr_destroy(&attr);
    if (rc != 0) {
        fprintf(stderr, "pthread_create failed: %d\n", rc);
        return 5;
    }

    void *ret = NULL;
    if (pthread_join(th, &ret) != 0) {
        perror("pthread_join");
        return 6;
    }
    if (ret != NULL || args.completed != 1000) {
        fprintf(stderr, "worker failed: ret=%p completed=%d\n", ret, args.completed);
        return 7;
    }

    printf("COMPLETED=%d\n", args.completed);
    return 0;
}
`

var expectedRC1Symbols = []string{
	"cuCtxDestroy",
	"cuCtxDestroy_v2",
	"cuCtxDisablePeerAccess",
	"cuCtxEnablePeerAccess",
	"cuDeviceGetAttribute",
	"cuDevicePrimaryCtxRelease",
	"cuDevicePrimaryCtxRelease_v2",
	"cuDevicePrimaryCtxReset",
	"cuDevicePrimaryCtxReset_v2",
	"cuGetProcAddress",
	"cuGetProcAddress_v2",
	"cuGetProcAddress_v2_ptsz",
	"cuGraphInstantiate",
	"cuGraphInstantiateWithFlags",
	"cuGraphInstantiateWithParams",
	"cuGraphInstantiateWithParams_ptsz",
	"cuGraphInstantiate_v2",
	"cuInit",
	"cuIpcCloseMemHandle",
	"cuIpcGetMemHandle",
	"cuIpcOpenMemHandle",
	"cuIpcOpenMemHandle_v2",
	"cuMemAlloc_v2",
	"cuMemCreate",
	"cuMemExportToShareableHandle",
	"cuMemFree_v2",
	"cuMemGetAddressRange_v2",
	"cuMemGetAllocationPropertiesFromHandle",
	"cuMemImportFromShareableHandle",
	"cuMemMap",
	"cuMemRelease",
	"cuMemRetainAllocationHandle",
	"cuMemSetAccess",
	"cuMemUnmap",
	"cuMulticastAddDevice",
	"cuMulticastBindAddr",
	"cuMulticastBindAddr_v2",
	"cuMulticastBindMem",
	"cuMulticastBindMem_v2",
	"cuMulticastCreate",
	"cuMulticastUnbind",
	"cuPointerGetAttribute",
	"cudaGetDriverEntryPoint",
	"cudaGetDriverEntryPointByVersion",
	"cudaGetDriverEntryPointByVersion_ptsz",
	"cudaGetDriverEntryPoint_ptsz",
	"dlsym",
	"ioctl",
}

var forbiddenFilesystemSymbols = []string{
	"open",
	"open64",
	"openat",
	"openat64",
	"__open_2",
	"__open64_2",
	"__openat_2",
	"__openat64_2",
	"fopen",
	"fopen64",
	"opendir",
	"readdir",
	"readdir64",
	"closedir",
}

func findMusttailCC(t *testing.T) string {
	t.Helper()
	candidates := []string{"/opt/gcc-15/bin/gcc", "gcc"}
	for _, c := range candidates {
		path, err := exec.LookPath(c)
		if err != nil {
			continue
		}
		probe := exec.Command(path, "-std=gnu11", "-x", "c", "-", "-shared", "-fPIC", "-o", os.DevNull)
		probe.Stdin = strings.NewReader(`int f(int x); int g(int x) { __attribute__((musttail)) return f(x); }`)
		if err := probe.Run(); err == nil {
			return path
		}
	}
	t.Skip("GCC 15+ with musttail support is required to compile frontend.c")
	return ""
}

func TestCuInterposePureCUDASurfaceAndSmallStackPthread(t *testing.T) {
	cc := findMusttailCC(t)
	tmp := t.TempDir()

	incDir := filepath.Join(tmp, "include")
	if err := os.MkdirAll(incDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(incDir, "core_abi.h"), []byte(stubCoreABIHeader), 0o644); err != nil {
		t.Fatal(err)
	}

	prodSO := filepath.Join(tmp, "libcuinterpose.so")
	prodArgs := []string{
		"-std=gnu11", "-O2", "-Wall", "-Wextra", "-Werror",
		"-shared", "-fPIC", "-fvisibility=hidden",
		"-Wl,--build-id=sha1,-Bsymbolic-functions,--version-script=frontend/libcuinterpose.ldscript",
		"-I" + incDir,
		"frontend/frontend.c",
		"-o", prodSO,
		"-ldl", "-pthread",
	}
	if out, err := exec.Command(cc, prodArgs...).CombinedOutput(); err != nil {
		t.Fatalf("compile production libcuinterpose.so failed: %v\n%s", err, out)
	}

	if out, err := exec.Command("sh", "check-local-binding.sh", prodSO).CombinedOutput(); err != nil {
		t.Fatalf("check-local-binding.sh failed on production libcuinterpose.so: %v\n%s", err, out)
	}
	if out, err := exec.Command("sh", "check-glibc.sh", prodSO).CombinedOutput(); err != nil {
		t.Fatalf("check-glibc.sh failed on production libcuinterpose.so: %v\n%s", err, out)
	}

	nmOut, err := exec.Command("nm", "-D", "--defined-only", "--format=posix", prodSO).CombinedOutput()
	if err != nil {
		t.Fatalf("nm -D --defined-only failed: %v\n%s", err, nmOut)
	}

	var gotSymbols []string
	for _, line := range strings.Split(strings.TrimSpace(string(nmOut)), "\n") {
		fields := strings.Fields(line)
		if len(fields) == 0 {
			continue
		}
		sym := fields[0]
		if idx := strings.IndexByte(sym, '@'); idx >= 0 {
			sym = sym[:idx]
		}
		gotSymbols = append(gotSymbols, sym)
	}
	slices.Sort(gotSymbols)
	gotSymbols = slices.Compact(gotSymbols)

	for _, forbidden := range forbiddenFilesystemSymbols {
		if slices.Contains(gotSymbols, forbidden) {
			t.Fatalf("production libcuinterpose.so exported forbidden filesystem symbol %q; got symbols: %v", forbidden, gotSymbols)
		}
	}

	wantSymbols := slices.Clone(expectedRC1Symbols)
	slices.Sort(wantSymbols)
	if !slices.Equal(gotSymbols, wantSymbols) {
		t.Fatalf("exported symbols mismatch:\n got (%d): %v\nwant (%d): %v",
			len(gotSymbols), gotSymbols, len(wantSymbols), wantSymbols)
	}

	probeC := filepath.Join(tmp, "small_stack_probe.c")
	if err := os.WriteFile(probeC, []byte(smallStackThreadProbeSource), 0o644); err != nil {
		t.Fatal(err)
	}
	probeBin := filepath.Join(tmp, "small_stack_probe")
	if out, err := exec.Command(cc, "-std=gnu11", "-O2", "-Wall", "-Wextra", "-Werror", probeC, "-o", probeBin, "-pthread").CombinedOutput(); err != nil {
		t.Fatalf("compile 64 KiB stack probe failed: %v\n%s", err, out)
	}

	workDir := filepath.Join(tmp, "work")
	if err := os.MkdirAll(workDir, 0o755); err != nil {
		t.Fatal(err)
	}
	sampleFile := filepath.Join(workDir, "sample.txt")
	if err := os.WriteFile(sampleFile, []byte("small-stack-ok\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	cmd := exec.Command(probeBin, workDir, sampleFile)
	cmd.Env = []string{
		"PATH=/usr/bin:/bin",
		"LD_PRELOAD=" + prodSO,
	}
	probeOut, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("64 KiB pthread probe crashed or failed under LD_PRELOAD=%s: %v\n%s", prodSO, err, probeOut)
	}
	if strings.TrimSpace(string(probeOut)) != "COMPLETED=1000" {
		t.Fatalf("unexpected probe output %q, want COMPLETED=1000", string(probeOut))
	}
}

func TestFrontendInterceptsGraphInstantiateAndDeviceAttribute(t *testing.T) {
	cc := findMusttailCC(t)
	tmp := t.TempDir()

	incDir := filepath.Join(tmp, "include")
	if err := os.MkdirAll(incDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(incDir, "core_abi.h"), []byte(stubCoreABIHeader), 0o644); err != nil {
		t.Fatal(err)
	}

	prodSO := filepath.Join(tmp, "libcuinterpose.so")
	prodArgs := []string{
		"-std=gnu11", "-O2", "-Wall", "-Wextra", "-Werror",
		"-shared", "-fPIC", "-fvisibility=hidden",
		"-Wl,--build-id=sha1,-Bsymbolic-functions,--version-script=frontend/libcuinterpose.ldscript",
		"-I" + incDir,
		"frontend/frontend.c",
		"-o", prodSO,
		"-ldl", "-pthread",
	}
	if out, err := exec.Command(cc, prodArgs...).CombinedOutput(); err != nil {
		t.Fatalf("compile libcuinterpose.so failed: %v\n%s", err, out)
	}

	mockDriverC := filepath.Join(tmp, "mock_cuda.c")
	const mockDriverSrc = `
#include "core_abi.h"
#include <string.h>

__attribute__((visibility("default")))
CUresult cuInit(unsigned flags) { (void)flags; return CUDA_SUCCESS; }

__attribute__((visibility("default")))
CUresult cuDeviceGetAttribute(int *pi, CUdevice_attribute attrib, CUdevice dev) {
    (void)dev;
    *pi = (attrib == 124) ? 1 : 7;
    return CUDA_SUCCESS;
}

__attribute__((visibility("default")))
CUresult cuGraphInstantiateWithFlags(CUgraphExec *phGraphExec, CUgraph hGraph, unsigned long long flags) {
    (void)hGraph;
    (void)flags;
    if (phGraphExec) *phGraphExec = (CUgraphExec)(uintptr_t)0xfeed;
    return CUDA_SUCCESS;
}

__attribute__((visibility("default")))
CUresult cuGetProcAddress_v2(const char *symbol, void **pfn, int cudaVersion, cuuint64_t flags, CUdriverProcAddressQueryResult *symbolStatus) {
    (void)cudaVersion;
    (void)flags;
    if (strcmp(symbol, "cuGraphInstantiate") == 0 || strcmp(symbol, "cuGraphInstantiateWithFlags") == 0) {
        *pfn = (void *)&cuGraphInstantiateWithFlags;
        if (symbolStatus) *symbolStatus = CU_GET_PROC_ADDRESS_SUCCESS;
        return CUDA_SUCCESS;
    }
    if (strcmp(symbol, "cuDeviceGetAttribute") == 0) {
        *pfn = (void *)&cuDeviceGetAttribute;
        if (symbolStatus) *symbolStatus = CU_GET_PROC_ADDRESS_SUCCESS;
        return CUDA_SUCCESS;
    }
    *pfn = NULL;
    if (symbolStatus) *symbolStatus = CU_GET_PROC_ADDRESS_SYMBOL_NOT_FOUND;
    return CUDA_SUCCESS;
}
`
	if err := os.WriteFile(mockDriverC, []byte(mockDriverSrc), 0o644); err != nil {
		t.Fatal(err)
	}
	driverSO := filepath.Join(tmp, "libcuda.so.1")
	if out, err := exec.Command(cc, "-std=gnu11", "-O2", "-Wall", "-Wextra", "-Werror", "-shared", "-fPIC", "-Wl,-soname,libcuda.so.1", "-I"+incDir, mockDriverC, "-o", driverSO).CombinedOutput(); err != nil {
		t.Fatalf("compile mock libcuda.so.1 failed: %v\n%s", err, out)
	}

	mockCoreC := filepath.Join(tmp, "mock_core.c")
	const mockCoreSrc = `
#include "core_abi.h"
#include <stdlib.h>
#include <string.h>

static struct FrontendAbi saved_frontend;
static int graph_count = 0;

static CUresult ensure_init(void) { return CUDA_SUCCESS; }
static void notify_graph(void) { graph_count += 1; }
static CUresult dev_get_attr(int *out, CUdevice_attribute attr, CUdevice dev) {
    CUresult (*fn)(int *, CUdevice_attribute, CUdevice) = saved_frontend.resolve("cuDeviceGetAttribute");
    if (!fn) return CUDA_ERROR_NOT_INITIALIZED;
    CUresult rc = fn(out, attr, dev);
    if (rc == CUDA_SUCCESS && attr == 124 && getenv("CUINTERPOSE_DISABLE_DMABUF")) {
        *out = 0;
    }
    if (rc == CUDA_SUCCESS && attr == 999) {
        *out = graph_count;
    }
    return rc;
}

#define STUB_FN(name, sig) static CUresult stub_##name sig { return CUDA_ERROR_NOT_INITIALIZED; }
STUB_FN(cuCtxEnablePeerAccess, (CUcontext a, uint32_t b))
STUB_FN(cuCtxDisablePeerAccess, (CUcontext a))
STUB_FN(cuCtxDestroy, (CUcontext a))
STUB_FN(cuCtxDestroy_v2, (CUcontext a))
STUB_FN(cuDevicePrimaryCtxRelease, (CUdevice a))
STUB_FN(cuDevicePrimaryCtxRelease_v2, (CUdevice a))
STUB_FN(cuDevicePrimaryCtxReset, (CUdevice a))
STUB_FN(cuDevicePrimaryCtxReset_v2, (CUdevice a))
STUB_FN(cuMemAlloc_v2, (CUdeviceptr *a, size_t b))
STUB_FN(cuMemFree_v2, (CUdeviceptr a))
STUB_FN(cuMemGetAddressRange_v2, (CUdeviceptr *a, size_t *b, CUdeviceptr c))
STUB_FN(cuPointerGetAttribute, (void *a, CUpointer_attribute b, CUdeviceptr c))
STUB_FN(cuIpcGetMemHandle, (CUipcMemHandle *a, CUdeviceptr b))
STUB_FN(cuIpcOpenMemHandle, (CUdeviceptr *a, CUipcMemHandle b, uint32_t c))
STUB_FN(cuIpcOpenMemHandle_v2, (CUdeviceptr *a, CUipcMemHandle b, uint32_t c))
STUB_FN(cuIpcCloseMemHandle, (CUdeviceptr a))
STUB_FN(cuMemCreate, (CUmemGenericAllocationHandle *a, size_t b, const CUmemAllocationProp *c, unsigned long long d))
STUB_FN(cuMemRelease, (CUmemGenericAllocationHandle a))
STUB_FN(cuMemRetainAllocationHandle, (CUmemGenericAllocationHandle *a, void *b))
STUB_FN(cuMemMap, (CUdeviceptr a, size_t b, size_t c, CUmemGenericAllocationHandle d, unsigned long long e))
STUB_FN(cuMemUnmap, (CUdeviceptr a, size_t b))
STUB_FN(cuMemSetAccess, (CUdeviceptr a, size_t b, const CUmemAccessDesc *c, size_t d))
STUB_FN(cuMemExportToShareableHandle, (void *a, CUmemGenericAllocationHandle b, CUmemAllocationHandleType c, unsigned long long d))
STUB_FN(cuMemImportFromShareableHandle, (CUmemGenericAllocationHandle *a, void *b, CUmemAllocationHandleType c))
STUB_FN(cuMemGetAllocationPropertiesFromHandle, (CUmemAllocationProp *a, CUmemGenericAllocationHandle b))
STUB_FN(cuMulticastCreate, (CUmemGenericAllocationHandle *a, const CUmulticastObjectProp *b))
STUB_FN(cuMulticastAddDevice, (CUmemGenericAllocationHandle a, CUdevice b))
STUB_FN(cuMulticastBindMem, (CUmemGenericAllocationHandle a, size_t b, CUmemGenericAllocationHandle c, size_t d, size_t e, unsigned long long f))
STUB_FN(cuMulticastBindMem_v2, (CUmemGenericAllocationHandle a, CUdevice b, size_t c, CUmemGenericAllocationHandle d, size_t e, size_t f, unsigned long long g))
STUB_FN(cuMulticastBindAddr, (CUmemGenericAllocationHandle a, size_t b, CUdeviceptr c, size_t d, unsigned long long e))
STUB_FN(cuMulticastBindAddr_v2, (CUmemGenericAllocationHandle a, CUdevice b, size_t c, CUdeviceptr d, size_t e, unsigned long long f))
STUB_FN(cuMulticastUnbind, (CUmemGenericAllocationHandle a, CUdevice b, size_t c, size_t d))

static const struct BackendAbi table = {
    ABI_VERSION,
    sizeof(struct BackendAbi),
    ensure_init,
    notify_graph,
    dev_get_attr,
    stub_cuCtxEnablePeerAccess,
    stub_cuCtxDisablePeerAccess,
    stub_cuCtxDestroy,
    stub_cuCtxDestroy_v2,
    stub_cuDevicePrimaryCtxRelease,
    stub_cuDevicePrimaryCtxRelease_v2,
    stub_cuDevicePrimaryCtxReset,
    stub_cuDevicePrimaryCtxReset_v2,
    stub_cuMemAlloc_v2,
    stub_cuMemFree_v2,
    stub_cuMemGetAddressRange_v2,
    stub_cuPointerGetAttribute,
    stub_cuIpcGetMemHandle,
    stub_cuIpcOpenMemHandle,
    stub_cuIpcOpenMemHandle_v2,
    stub_cuIpcCloseMemHandle,
    stub_cuMemCreate,
    stub_cuMemRelease,
    stub_cuMemRetainAllocationHandle,
    stub_cuMemMap,
    stub_cuMemUnmap,
    stub_cuMemSetAccess,
    stub_cuMemExportToShareableHandle,
    stub_cuMemImportFromShareableHandle,
    stub_cuMemGetAllocationPropertiesFromHandle,
    stub_cuMulticastCreate,
    stub_cuMulticastAddDevice,
    stub_cuMulticastBindMem,
    stub_cuMulticastBindMem_v2,
    stub_cuMulticastBindAddr,
    stub_cuMulticastBindAddr_v2,
    stub_cuMulticastUnbind,
};

__attribute__((visibility("default")))
CUresult cuinterpose_core_init(const struct FrontendAbi *frontend, const struct BackendAbi **out) {
    saved_frontend = *frontend;
    *out = &table;
    return CUDA_SUCCESS;
}
`
	if err := os.WriteFile(mockCoreC, []byte(mockCoreSrc), 0o644); err != nil {
		t.Fatal(err)
	}
	coreSO := filepath.Join(tmp, "libcuinterpose_core.so")
	if out, err := exec.Command(cc, "-std=gnu11", "-O2", "-Wall", "-Wextra", "-Wno-unused-parameter", "-Werror", "-shared", "-fPIC", "-I"+incDir, mockCoreC, "-o", coreSO).CombinedOutput(); err != nil {
		t.Fatalf("compile mock libcuinterpose_core.so failed: %v\n%s", err, out)
	}

	harnessC := filepath.Join(tmp, "graph_dmabuf_probe.c")
	const harnessSrc = `
#define _GNU_SOURCE
#include "core_abi.h"
#include <dlfcn.h>
#include <stdio.h>

int main(void) {
    void *drv = dlopen("libcuda.so.1", RTLD_NOW | RTLD_LOCAL);
    if (!drv) return 10;
    CUresult (*init_fn)(unsigned) = dlsym(drv, "cuInit");
    if (!init_fn || init_fn(0) != CUDA_SUCCESS) return 11;

    CUresult (*q_fn)(const char *, void **, int, cuuint64_t, CUdriverProcAddressQueryResult *) =
        dlsym(drv, "cuGetProcAddress_v2");
    if (!q_fn) return 12;

    void *attr_ptr = NULL;
    CUdriverProcAddressQueryResult st = CU_GET_PROC_ADDRESS_SYMBOL_NOT_FOUND;
    if (q_fn("cuDeviceGetAttribute", &attr_ptr, 13000, 0, &st) != CUDA_SUCCESS || !attr_ptr || st != CU_GET_PROC_ADDRESS_SUCCESS)
        return 13;
    CUresult (*attr_fn)(int *, CUdevice_attribute, CUdevice) = attr_ptr;

    int dmabuf = -1, other = -1, graphs = -1;
    if (attr_fn(&dmabuf, 124, 0) != CUDA_SUCCESS || attr_fn(&other, 7, 0) != CUDA_SUCCESS)
        return 14;

    void *graph_ptr = NULL;
    if (q_fn("cuGraphInstantiate", &graph_ptr, 13000, 0, &st) != CUDA_SUCCESS || !graph_ptr || st != CU_GET_PROC_ADDRESS_SUCCESS)
        return 15;
    CUresult (*graph_fn)(CUgraphExec *, CUgraph, unsigned long long) = graph_ptr;
    CUgraphExec exec = NULL;
    if (graph_fn(&exec, NULL, 0) != CUDA_SUCCESS || exec != (CUgraphExec)(uintptr_t)0xfeed)
        return 16;

    if (attr_fn(&graphs, 999, 0) != CUDA_SUCCESS)
        return 17;

    printf("DMABUF=%d OTHER=%d GRAPHS=%d\n", dmabuf, other, graphs);
    return 0;
}
`
	if err := os.WriteFile(harnessC, []byte(harnessSrc), 0o644); err != nil {
		t.Fatal(err)
	}
	harnessBin := filepath.Join(tmp, "graph_dmabuf_probe")
	if out, err := exec.Command(cc, "-std=gnu11", "-O2", "-Wall", "-Wextra", "-Werror", "-I"+incDir, harnessC, "-o", harnessBin, "-ldl").CombinedOutput(); err != nil {
		t.Fatalf("compile graph_dmabuf_probe failed: %v\n%s", err, out)
	}

	runProbe := func(disableDMABuf bool) string {
		cmd := exec.Command(harnessBin)
		cmd.Env = []string{
			"PATH=/usr/bin:/bin",
			"LD_LIBRARY_PATH=" + tmp,
			"LD_PRELOAD=" + prodSO,
		}
		if disableDMABuf {
			cmd.Env = append(cmd.Env, "CUINTERPOSE_DISABLE_DMABUF=1")
		}
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("probe (disableDMABuf=%v) failed: %v\n%s", disableDMABuf, err, out)
		}
		return strings.TrimSpace(string(out))
	}

	if got := runProbe(false); got != "DMABUF=1 OTHER=7 GRAPHS=1" {
		t.Fatalf("default probe output = %q, want DMABUF=1 OTHER=7 GRAPHS=1", got)
	}
	if got := runProbe(true); got != "DMABUF=0 OTHER=7 GRAPHS=1" {
		t.Fatalf("CUINTERPOSE_DISABLE_DMABUF=1 probe output = %q, want DMABUF=0 OTHER=7 GRAPHS=1", got)
	}
}

func TestFrontendSelectiveFailOpenVsMemoryFailClosed(t *testing.T) {
	cc := findMusttailCC(t)
	tmp := t.TempDir()

	incDir := filepath.Join(tmp, "include")
	if err := os.MkdirAll(incDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(incDir, "core_abi.h"), []byte(stubCoreABIHeader), 0o644); err != nil {
		t.Fatal(err)
	}

	// Build libcuinterpose.so in an isolated directory WITHOUT libcuinterpose_core.so
	// so backend() is unavailable, plus test unaliased driver symbols in finish_query.
	noCoreDir := filepath.Join(tmp, "no-core")
	if err := os.MkdirAll(noCoreDir, 0o755); err != nil {
		t.Fatal(err)
	}
	prodSO := filepath.Join(noCoreDir, "libcuinterpose.so")
	prodArgs := []string{
		"-std=gnu11", "-O2", "-Wall", "-Wextra", "-Werror",
		"-shared", "-fPIC", "-fvisibility=hidden",
		"-Wl,--build-id=sha1,-Bsymbolic-functions,--version-script=frontend/libcuinterpose.ldscript",
		"-I" + incDir,
		"frontend/frontend.c",
		"-o", prodSO,
		"-ldl", "-pthread",
	}
	if out, err := exec.Command(cc, prodArgs...).CombinedOutput(); err != nil {
		t.Fatalf("compile libcuinterpose.so failed: %v\n%s", err, out)
	}

	mockDriverC := filepath.Join(tmp, "mock_cuda_failopen.c")
	const mockDriverSrc = `
#include "core_abi.h"
#include <string.h>

__attribute__((visibility("default")))
CUresult cuDeviceGetAttribute(int *pi, CUdevice_attribute attrib, CUdevice dev) {
    (void)dev;
    *pi = (attrib == 124) ? 1 : 99;
    return CUDA_SUCCESS;
}

__attribute__((visibility("default")))
CUresult cuGraphInstantiate_v99(CUgraphExec *phGraphExec, CUgraph hGraph, unsigned long long flags) {
    (void)hGraph;
    (void)flags;
    if (phGraphExec) *phGraphExec = (CUgraphExec)(uintptr_t)0xcafe;
    return CUDA_SUCCESS;
}

__attribute__((visibility("default")))
CUresult cuMemAlloc_v99(CUdeviceptr *dptr, size_t bytesize) {
    (void)bytesize;
    if (dptr) *dptr = 0xdeadbeefULL;
    return CUDA_SUCCESS;
}

__attribute__((visibility("default")))
CUresult cuMemAlloc_v2(CUdeviceptr *dptr, size_t bytesize) {
    (void)bytesize;
    if (dptr) *dptr = 0xdeadbeefULL;
    return CUDA_SUCCESS;
}

__attribute__((visibility("default")))
CUresult cuMemCreate(CUmemGenericAllocationHandle *handle, size_t size, const CUmemAllocationProp *prop, unsigned long long flags) {
    (void)size; (void)prop; (void)flags;
    if (handle) *handle = 0xbad0ULL;
    return CUDA_SUCCESS;
}

__attribute__((visibility("default")))
CUresult cuCtxDestroy_v2(CUcontext ctx) {
    (void)ctx;
    return CUDA_SUCCESS;
}

__attribute__((visibility("default")))
CUresult cuGetProcAddress_v2(const char *symbol, void **pfn, int cudaVersion, cuuint64_t flags, CUdriverProcAddressQueryResult *symbolStatus) {
    (void)cudaVersion;
    (void)flags;
    if (strcmp(symbol, "cuDeviceGetAttribute") == 0) {
        *pfn = (void *)&cuDeviceGetAttribute;
        if (symbolStatus) *symbolStatus = CU_GET_PROC_ADDRESS_SUCCESS;
        return CUDA_SUCCESS;
    }
    if (strcmp(symbol, "cuGraphInstantiate") == 0 || strcmp(symbol, "cuGraphInstantiate_v99") == 0) {
        *pfn = (void *)&cuGraphInstantiate_v99;
        if (symbolStatus) *symbolStatus = CU_GET_PROC_ADDRESS_SUCCESS;
        return CUDA_SUCCESS;
    }
    if (strcmp(symbol, "cuMemAlloc") == 0) {
        *pfn = (void *)&cuMemAlloc_v99;
        if (symbolStatus) *symbolStatus = CU_GET_PROC_ADDRESS_SUCCESS;
        return CUDA_SUCCESS;
    }
    if (strcmp(symbol, "cuMemCreate") == 0) {
        *pfn = (void *)&cuMemCreate;
        if (symbolStatus) *symbolStatus = CU_GET_PROC_ADDRESS_SUCCESS;
        return CUDA_SUCCESS;
    }
    if (strcmp(symbol, "cuCtxDestroy") == 0) {
        *pfn = (void *)&cuCtxDestroy_v2;
        if (symbolStatus) *symbolStatus = CU_GET_PROC_ADDRESS_SUCCESS;
        return CUDA_SUCCESS;
    }
    *pfn = NULL;
    if (symbolStatus) *symbolStatus = CU_GET_PROC_ADDRESS_SYMBOL_NOT_FOUND;
    return CUDA_SUCCESS;
}
`
	if err := os.WriteFile(mockDriverC, []byte(mockDriverSrc), 0o644); err != nil {
		t.Fatal(err)
	}
	driverSO := filepath.Join(tmp, "libcuda.so.1")
	if out, err := exec.Command(cc, "-std=gnu11", "-O2", "-Wall", "-Wextra", "-Werror", "-shared", "-fPIC", "-Wl,-soname,libcuda.so.1", "-I"+incDir, mockDriverC, "-o", driverSO).CombinedOutput(); err != nil {
		t.Fatalf("compile mock libcuda.so.1 failed: %v\n%s", err, out)
	}

	probeC := filepath.Join(tmp, "selective_failopen_probe.c")
	const probeSrc = `
#define _GNU_SOURCE
#include "core_abi.h"
#include <dlfcn.h>
#include <stdio.h>

int main(void) {
    // 0. Before pre-dlopening libcuda.so.1, calling cuDeviceGetAttribute through the
    //    preloaded frontend wrapper must resolve_passthrough safely without unmapping.
    CUresult (*pre_attr_fn)(int *, CUdevice_attribute, CUdevice) =
        dlsym(RTLD_DEFAULT, "cuDeviceGetAttribute");
    if (!pre_attr_fn) return 8;
    int pre_val = -1;
    if (pre_attr_fn(&pre_val, 124, 0) != CUDA_SUCCESS || pre_val != 1)
        return 9;

    void *drv = dlopen("libcuda.so.1", RTLD_NOW | RTLD_LOCAL);
    if (!drv) return 10;

    CUresult (*q_fn)(const char *, void **, int, cuuint64_t, CUdriverProcAddressQueryResult *) =
        dlsym(drv, "cuGetProcAddress_v2");
    if (!q_fn) return 11;

    // 1. Optional hooks (cuDeviceGetAttribute, cuGraphInstantiate*) MUST fail open!
    void *attr_ptr = NULL;
    CUdriverProcAddressQueryResult st = CU_GET_PROC_ADDRESS_SYMBOL_NOT_FOUND;
    if (q_fn("cuDeviceGetAttribute", &attr_ptr, 13000, 0, &st) != CUDA_SUCCESS || !attr_ptr || st != CU_GET_PROC_ADDRESS_SUCCESS)
        return 12;
    CUresult (*attr_fn)(int *, CUdevice_attribute, CUdevice) = attr_ptr;
    int val = -1;
    if (attr_fn(&val, 124, 0) != CUDA_SUCCESS || val != 1)
        return 13;

    void *graph_ptr = NULL;
    st = CU_GET_PROC_ADDRESS_SYMBOL_NOT_FOUND;
    if (q_fn("cuGraphInstantiate", &graph_ptr, 13000, 0, &st) != CUDA_SUCCESS || !graph_ptr || st != CU_GET_PROC_ADDRESS_SUCCESS)
        return 14;
    CUresult (*graph_fn)(CUgraphExec *, CUgraph, unsigned long long) = graph_ptr;
    CUgraphExec gexec = NULL;
    if (graph_fn(&gexec, NULL, 0) != CUDA_SUCCESS || gexec != (CUgraphExec)(uintptr_t)0xcafe)
        return 15;

    // 2. Memory, VMM, and context hooks MUST remain strictly fail-closed!
    void *unaliased_alloc = (void *)0x1;
    st = CU_GET_PROC_ADDRESS_SUCCESS;
    if (q_fn("cuMemAlloc", &unaliased_alloc, 13000, 0, &st) != CUDA_SUCCESS || unaliased_alloc != NULL || st != CU_GET_PROC_ADDRESS_SYMBOL_NOT_FOUND)
        return 20;

    void *mem_create_ptr = NULL;
    st = CU_GET_PROC_ADDRESS_SYMBOL_NOT_FOUND;
    if (q_fn("cuMemCreate", &mem_create_ptr, 13000, 0, &st) != CUDA_SUCCESS || !mem_create_ptr || st != CU_GET_PROC_ADDRESS_SUCCESS)
        return 21;
    CUresult (*mem_create_fn)(CUmemGenericAllocationHandle *, size_t, const CUmemAllocationProp *, unsigned long long) = mem_create_ptr;
    CUmemGenericAllocationHandle h = 77;
    if (mem_create_fn(&h, 4096, NULL, 0) != CUDA_ERROR_NOT_INITIALIZED || h != 77)
        return 22;

    CUresult (*dlsym_alloc)(CUdeviceptr *, size_t) = dlsym(drv, "cuMemAlloc_v2");
    CUdeviceptr dptr = 88;
    if (!dlsym_alloc || dlsym_alloc(&dptr, 4096) != CUDA_ERROR_NOT_INITIALIZED || dptr != 88)
        return 23;

    void *ctx_destroy_ptr = NULL;
    st = CU_GET_PROC_ADDRESS_SYMBOL_NOT_FOUND;
    if (q_fn("cuCtxDestroy", &ctx_destroy_ptr, 13000, 0, &st) != CUDA_SUCCESS || !ctx_destroy_ptr)
        return 24;
    CUresult (*ctx_destroy_fn)(CUcontext) = ctx_destroy_ptr;
    if (ctx_destroy_fn(NULL) != CUDA_ERROR_NOT_INITIALIZED)
        return 25;

    printf("SELECTIVE_FAILOPEN_OK\n");
    return 0;
}
`
	if err := os.WriteFile(probeC, []byte(probeSrc), 0o644); err != nil {
		t.Fatal(err)
	}
	probeBin := filepath.Join(tmp, "selective_failopen_probe")
	if out, err := exec.Command(cc, "-std=gnu11", "-O2", "-Wall", "-Wextra", "-Werror", "-I"+incDir, probeC, "-o", probeBin, "-ldl").CombinedOutput(); err != nil {
		t.Fatalf("compile selective_failopen_probe failed: %v\n%s", err, out)
	}

	cmd := exec.Command(probeBin)
	cmd.Env = []string{
		"PATH=/usr/bin:/bin",
		"LD_LIBRARY_PATH=" + tmp,
		"LD_PRELOAD=" + prodSO,
	}
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("selective_failopen_probe failed: %v\n%s", err, out)
	}
	if strings.TrimSpace(string(out)) != "SELECTIVE_FAILOPEN_OK" {
		t.Fatalf("unexpected probe output %q, want SELECTIVE_FAILOPEN_OK", string(out))
	}

	// Direct exercise of resolve_passthrough(RTLD_LOCAL | RTLD_NODELETE) + dlclose when
	// the caller has NOT pre-dlopened libcuda.so.1 and resolve() returns NULL (e.g. symbol
	// provided by a DT_NEEDED helper library outside retain_cuda_library's direct link_map).
	passthroughDir := filepath.Join(tmp, "passthrough-unloaded")
	if err := os.MkdirAll(passthroughDir, 0o755); err != nil {
		t.Fatal(err)
	}
	implC := filepath.Join(passthroughDir, "cuda_passthrough_impl.c")
	const implSrc = `
#include "core_abi.h"

__attribute__((visibility("default")))
CUresult cuDeviceGetAttribute(int *pi, CUdevice_attribute attrib, CUdevice dev) {
    (void)dev;
    *pi = (attrib == 124) ? 42 : 7;
    return CUDA_SUCCESS;
}
`
	if err := os.WriteFile(implC, []byte(implSrc), 0o644); err != nil {
		t.Fatal(err)
	}
	implSO := filepath.Join(passthroughDir, "libcuda_passthrough_impl.so")
	if out, err := exec.Command(cc, "-std=gnu11", "-O2", "-Wall", "-Wextra", "-Werror", "-shared", "-fPIC", "-Wl,-soname,libcuda_passthrough_impl.so", "-I"+incDir, implC, "-o", implSO).CombinedOutput(); err != nil {
		t.Fatalf("compile libcuda_passthrough_impl.so failed: %v\n%s", err, out)
	}

	shimDrvC := filepath.Join(passthroughDir, "shim_cuda.c")
	if err := os.WriteFile(shimDrvC, []byte("int cuda_shim_anchor(void) { return 0; }\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	shimDrvSO := filepath.Join(passthroughDir, "libcuda.so.1")
	if out, err := exec.Command(cc, "-std=gnu11", "-O2", "-Wall", "-Wextra", "-Werror", "-shared", "-fPIC", "-Wl,-soname,libcuda.so.1", "-Wl,--no-as-needed", implSO, shimDrvC, "-o", shimDrvSO).CombinedOutput(); err != nil {
		t.Fatalf("compile passthrough libcuda.so.1 failed: %v\n%s", err, out)
	}

	unloadedProbeC := filepath.Join(passthroughDir, "unloaded_passthrough_probe.c")
	const unloadedProbeSrc = `
#define _GNU_SOURCE
#include "core_abi.h"
#include <dlfcn.h>
#include <stdio.h>

int main(void) {
    // Verify libcuda.so.1 is NOT pre-loaded before calling cuDeviceGetAttribute.
    if (dlopen("libcuda.so.1", RTLD_LAZY | RTLD_NOLOAD) != NULL)
        return 30;

    CUresult (*attr_fn)(int *, CUdevice_attribute, CUdevice) =
        dlsym(RTLD_DEFAULT, "cuDeviceGetAttribute");
    if (!attr_fn)
        return 31;

    int val = -1;
    if (attr_fn(&val, 124, 0) != CUDA_SUCCESS || val != 42)
        return 32;
    if (attr_fn(&val, 1, 0) != CUDA_SUCCESS || val != 7)
        return 33;

    printf("PASSTHROUGH_NODELETE_OK\n");
    return 0;
}
`
	if err := os.WriteFile(unloadedProbeC, []byte(unloadedProbeSrc), 0o644); err != nil {
		t.Fatal(err)
	}
	unloadedProbeBin := filepath.Join(passthroughDir, "unloaded_passthrough_probe")
	if out, err := exec.Command(cc, "-std=gnu11", "-O2", "-Wall", "-Wextra", "-Werror", "-I"+incDir, unloadedProbeC, "-o", unloadedProbeBin, "-ldl").CombinedOutput(); err != nil {
		t.Fatalf("compile unloaded_passthrough_probe failed: %v\n%s", err, out)
	}

	unloadedCmd := exec.Command(unloadedProbeBin)
	unloadedCmd.Env = []string{
		"PATH=/usr/bin:/bin",
		"LD_LIBRARY_PATH=" + passthroughDir,
		"LD_PRELOAD=" + prodSO,
	}
	unloadedOut, err := unloadedCmd.CombinedOutput()
	if err != nil {
		t.Fatalf("unloaded_passthrough_probe crashed or failed (RTLD_NODELETE regression): %v\n%s", err, unloadedOut)
	}
	if strings.TrimSpace(string(unloadedOut)) != "PASSTHROUGH_NODELETE_OK" {
		t.Fatalf("unexpected unloaded_passthrough_probe output %q, want PASSTHROUGH_NODELETE_OK", string(unloadedOut))
	}
}

func TestFrontendDlsymChainsWithNCCLGateBothOrders(t *testing.T) {
	cc := findMusttailCC(t)
	tmp := t.TempDir()

	incDir := filepath.Join(tmp, "include")
	if err := os.MkdirAll(incDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(incDir, "core_abi.h"), []byte(stubCoreABIHeader), 0o644); err != nil {
		t.Fatal(err)
	}

	noCoreDir := filepath.Join(tmp, "no-core")
	if err := os.MkdirAll(noCoreDir, 0o755); err != nil {
		t.Fatal(err)
	}
	prodSO := filepath.Join(noCoreDir, "libcuinterpose.so")
	prodArgs := []string{
		"-std=gnu11", "-O2", "-Wall", "-Wextra", "-Werror",
		"-shared", "-fPIC", "-fvisibility=hidden",
		"-Wl,--build-id=sha1,-Bsymbolic-functions,--version-script=frontend/libcuinterpose.ldscript",
		"-I" + incDir,
		"frontend/frontend.c",
		"-o", prodSO,
		"-ldl", "-pthread",
	}
	if out, err := exec.Command(cc, prodArgs...).CombinedOutput(); err != nil {
		t.Fatalf("compile libcuinterpose.so failed: %v\n%s", err, out)
	}
	if out, err := exec.Command("sh", "check-local-binding.sh", prodSO).CombinedOutput(); err != nil {
		t.Fatalf("check-local-binding.sh on libcuinterpose.so failed: %v\n%s", err, out)
	}
	if out, err := exec.Command("sh", "check-glibc.sh", prodSO).CombinedOutput(); err != nil {
		t.Fatalf("check-glibc.sh on libcuinterpose.so failed: %v\n%s", err, out)
	}

	gateSO := filepath.Join(tmp, "libhibernaut_nccl_gate.so")
	gateArgs := []string{
		"-std=gnu11", "-O2", "-D_FORTIFY_SOURCE=3", "-Wall", "-Wextra", "-Werror",
		"-fPIC", "-fvisibility=hidden", "-shared", "-Wl,-Bsymbolic-functions",
		filepath.Join("..", "nccl-gate", "libhibernaut_nccl_gate.c"),
		"-o", gateSO,
		"-ldl", "-lpthread",
	}
	if out, err := exec.Command(cc, gateArgs...).CombinedOutput(); err != nil {
		t.Fatalf("compile libhibernaut_nccl_gate.so failed: %v\n%s", err, out)
	}
	if out, err := exec.Command("sh", "check-glibc.sh", gateSO).CombinedOutput(); err != nil {
		t.Fatalf("check-glibc.sh on libhibernaut_nccl_gate.so failed: %v\n%s", err, out)
	}
	if out, err := exec.Command("sh", "check-local-binding.sh", gateSO).CombinedOutput(); err != nil {
		t.Fatalf("check-local-binding.sh on libhibernaut_nccl_gate.so failed: %v\n%s", err, out)
	}

	mockDrvC := filepath.Join(tmp, "mock_cuda_chain.c")
	const mockDrvSrc = `
#include "core_abi.h"
CUresult cuInit(unsigned flags) { (void)flags; return CUDA_SUCCESS; }
CUresult cuMemAlloc_v2(CUdeviceptr *dptr, size_t n) { (void)n; if (dptr) *dptr = 0xdeadULL; return CUDA_SUCCESS; }
CUresult cuDriverGetVersion(int *v) { if (v) *v = 12080; return CUDA_SUCCESS; }
`
	if err := os.WriteFile(mockDrvC, []byte(mockDrvSrc), 0o644); err != nil {
		t.Fatal(err)
	}
	drvSO := filepath.Join(tmp, "libcuda.so.1")
	if out, err := exec.Command(cc, "-std=gnu11", "-O2", "-Wall", "-Wextra", "-Werror", "-shared", "-fPIC", "-Wl,-soname,libcuda.so.1", "-I"+incDir, mockDrvC, "-o", drvSO).CombinedOutput(); err != nil {
		t.Fatalf("compile mock libcuda.so.1 failed: %v\n%s", err, out)
	}

	mockNCCLC := filepath.Join(tmp, "mock_nccl_chain.c")
	const mockNCCLSrc = `
#include <stdatomic.h>
#include <stddef.h>
_Atomic int mock_ar_calls = 0;
static _Atomic int g_nccl_ifunc_resolves = 0;
static _Atomic int g_gated_ifunc_resolves = 0;
static _Atomic int g_other_ifunc_resolves = 0;
int ncclGetVersion(int *v) { if (v) *v = 22105; return 0; }
int ncclGroupStart(void) { return 0; }
int ncclGroupEnd(void) { return 0; }
int ncclAllReduce(const void *s, void *r, size_t c, int d, int o, void *cm, void *st) {
    (void)s; (void)r; (void)c; (void)d; (void)o; (void)cm; (void)st;
    atomic_fetch_add(&mock_ar_calls, 1);
    return 0;
}
static int ncclIfuncProbe_impl(void) { return 101; }
static int (*resolve_ncclIfuncProbe(void))(void) {
    atomic_fetch_add(&g_nccl_ifunc_resolves, 1);
    return ncclIfuncProbe_impl;
}
int ncclIfuncProbe(void) __attribute__((ifunc("resolve_ncclIfuncProbe")));

static int ncclBroadcast_impl(const void *s, void *r, size_t c, int d, int root, void *cm, void *st) {
    (void)s; (void)r; (void)c; (void)d; (void)root; (void)cm; (void)st;
    return 0;
}
static int (*resolve_ncclBroadcast(void))(const void *, void *, size_t, int, int, void *, void *) {
    atomic_fetch_add(&g_gated_ifunc_resolves, 1);
    return ncclBroadcast_impl;
}
int ncclBroadcast(const void *, void *, size_t, int, int, void *, void *) __attribute__((ifunc("resolve_ncclBroadcast")));

static int otherIfuncProbe_impl(void) { return 202; }
static int (*resolve_otherIfuncProbe(void))(void) {
    atomic_fetch_add(&g_other_ifunc_resolves, 1);
    return otherIfuncProbe_impl;
}
int otherIfuncProbe(void) __attribute__((ifunc("resolve_otherIfuncProbe")));

int get_nccl_ifunc_resolves(void) { return atomic_load(&g_nccl_ifunc_resolves); }
int get_gated_ifunc_resolves(void) { return atomic_load(&g_gated_ifunc_resolves); }
int get_other_ifunc_resolves(void) { return atomic_load(&g_other_ifunc_resolves); }
`
	if err := os.WriteFile(mockNCCLC, []byte(mockNCCLSrc), 0o644); err != nil {
		t.Fatal(err)
	}
	ncclSO := filepath.Join(tmp, "libxla_nccl_local.so")
	if out, err := exec.Command(cc, "-std=gnu11", "-O2", "-Wall", "-Wextra", "-Werror", "-shared", "-fPIC", mockNCCLC, "-o", ncclSO).CombinedOutput(); err != nil {
		t.Fatalf("compile mock libxla_nccl_local.so failed: %v\n%s", err, out)
	}

	probeC := filepath.Join(tmp, "chain_probe.c")
	const probeSrc = `
#define _GNU_SOURCE
#include "core_abi.h"
#include <dlfcn.h>
#include <fcntl.h>
#include <stdatomic.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

struct gate_status {
    uint32_t magic;
    uint32_t version;
    _Atomic uint32_t flags;
    _Atomic uint32_t waiting;
    _Atomic uint64_t entered;
    _Atomic uint64_t issued;
    _Atomic uint64_t synced_at;
    _Atomic uint64_t parks;
    _Atomic uint32_t pid;
    _Atomic uint32_t stream_count;
    uint8_t reserved[72];
};

static int in_dso(void *addr, const char *needle) {
    Dl_info info;
    if (!addr || !dladdr(addr, &info) || !info.dli_fname) return 0;
    return strstr(info.dli_fname, needle) != NULL;
}

int main(int argc, char **argv) {
    if (argc != 3) return 2;
    const char *cmd_path = getenv("HIBERNAUT_GANG_CMD_PATH");
    if (!cmd_path) return 3;
    int fd = open(cmd_path, O_RDWR | O_CREAT | O_TRUNC, 0444);
    if (fd < 0) return 4;
    uint8_t page[4096];
    memset(page, 0, sizeof(page));
    uint32_t magic = 0x474e4748u, ver = 1u, seq = 2u;
    memcpy(page + 0, &magic, 4);
    memcpy(page + 4, &ver, 4);
    memcpy(page + 8, &seq, 4);
    if (pwrite(fd, page, sizeof(page), 0) != (ssize_t)sizeof(page)) return 5;
    close(fd);

    void *drv = dlopen(argv[1], RTLD_NOW | RTLD_LOCAL);
    void *nccl = dlopen(argv[2], RTLD_NOW | RTLD_LOCAL);
    if (!drv || !nccl) return 6;

    void *cu_init = dlsym(drv, "cuInit");
    CUresult (*cu_alloc)(CUdeviceptr *, size_t) = dlsym(drv, "cuMemAlloc_v2");
    CUresult (*cu_ver)(int *) = dlsym(drv, "cuDriverGetVersion");
    if (!in_dso(cu_init, "libcuinterpose.so")) return 10;
    if (!in_dso((void *)cu_alloc, "libcuinterpose.so")) return 11;
    if (!in_dso((void *)cu_ver, "libcuda.so.1")) return 12;
    CUdeviceptr dptr = 99;
    if (cu_alloc(&dptr, 4096) != CUDA_ERROR_NOT_INITIALIZED || dptr != 99) return 13;
    int dv = 0;
    if (cu_ver(&dv) != CUDA_SUCCESS || dv != 12080) return 14;

    int (*ar)(const void *, void *, size_t, int, int, void *, void *) = dlsym(nccl, "ncclAllReduce");
    int (*gs)(void) = dlsym(nccl, "ncclGroupStart");
    int (*ge)(void) = dlsym(nccl, "ncclGroupEnd");
    int (*nv)(int *) = dlsym(nccl, "ncclGetVersion");
    _Atomic int *ar_calls = dlsym(nccl, "mock_ar_calls");
    if (!in_dso((void *)ar, "libhibernaut_nccl_gate.so")) return 20;
    if (!in_dso((void *)gs, "libhibernaut_nccl_gate.so")) return 21;
    if (!in_dso((void *)ge, "libhibernaut_nccl_gate.so")) return 22;
    if (!in_dso((void *)nv, "libxla_nccl_local.so")) return 23;
    if (!ar_calls) return 24;
    int nver = 0;
    if (nv(&nver) != 0 || nver != 22105) return 25;

    if (ar(NULL, NULL, 4, 0, 0, NULL, (void *)0x1000) != 0) return 26;
    if (gs() != 0 || ar(NULL, NULL, 8, 0, 0, NULL, (void *)0x1000) != 0 || ge() != 0) return 27;

    struct gate_status *st = dlsym(RTLD_DEFAULT, "hibernaut_gate_status");
    if (!st || st->magic != 0x53474e48u) return 28;
    if (atomic_load(&st->entered) != 2 || atomic_load(&st->issued) != 2) return 29;
    if (atomic_load(ar_calls) != 2) return 30;

    (void)dlerror();
    if (dlsym(nccl, "ncclDoesNotExist") != NULL || dlerror() == NULL) return 31;
    (void)dlerror();
    if (dlsym(drv, "cuDoesNotExist") != NULL || dlerror() == NULL) return 32;

    pid_t (*gp)(void) = dlsym(RTLD_NEXT, "getpid");
    if (!gp || gp() != getpid()) return 33;

    int (*get_ni)(void) = dlsym(nccl, "get_nccl_ifunc_resolves");
    int (*get_gi)(void) = dlsym(nccl, "get_gated_ifunc_resolves");
    int (*get_oi)(void) = dlsym(nccl, "get_other_ifunc_resolves");
    if (!get_ni || !get_gi || !get_oi) return 34;
    if (get_ni() != 0 || get_gi() != 0 || get_oi() != 0) return 35;
    (void)dlerror();
    int (*ni)(void) = dlsym(nccl, "ncclIfuncProbe");
    if (!ni || dlerror() != NULL || ni() != 101 || get_ni() != 1) {
        fprintf(stderr, "ncclIfuncProbe resolves=%d\n", get_ni());
        return 36;
    }
    (void)dlerror();
    int (*bc)(const void *, void *, size_t, int, int, void *, void *) = dlsym(nccl, "ncclBroadcast");
    if (!bc || dlerror() != NULL || !in_dso((void *)bc, "libhibernaut_nccl_gate.so") || get_gi() != 1) {
        fprintf(stderr, "ncclBroadcast resolves=%d\n", get_gi());
        return 37;
    }
    if (bc(NULL, NULL, 4, 0, 0, NULL, (void *)0x1000) != 0) return 38;
    if (atomic_load(&st->entered) != 3 || atomic_load(&st->issued) != 3) return 39;
    (void)dlerror();
    int (*oi)(void) = dlsym(nccl, "otherIfuncProbe");
    if (!oi || dlerror() != NULL || oi() != 202 || get_oi() != 1) {
        fprintf(stderr, "otherIfuncProbe resolves=%d\n", get_oi());
        return 40;
    }

    printf("CHAIN_OK\n");
    return 0;
}
`
	if err := os.WriteFile(probeC, []byte(probeSrc), 0o644); err != nil {
		t.Fatal(err)
	}
	probeBin := filepath.Join(tmp, "chain_probe")
	if out, err := exec.Command(cc, "-std=gnu11", "-O2", "-Wall", "-Wextra", "-Werror", "-I"+incDir, probeC, "-o", probeBin, "-ldl").CombinedOutput(); err != nil {
		t.Fatalf("compile chain_probe failed: %v\n%s", err, out)
	}

	for _, tc := range []struct {
		name    string
		preload string
	}{
		{name: "cuinterpose_then_gate", preload: prodSO + ":" + gateSO},
		{name: "gate_then_cuinterpose", preload: gateSO + ":" + prodSO},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cmd := exec.Command(probeBin, drvSO, ncclSO)
			cmd.Env = []string{
				"PATH=/usr/bin:/bin",
				"LD_PRELOAD=" + tc.preload,
				"HIBERNAUT_GANG_CMD_PATH=" + filepath.Join(tmp, "cmd_"+tc.name),
			}
			out, err := cmd.CombinedOutput()
			if err != nil {
				t.Fatalf("chain_probe (%s) failed: %v\n%s", tc.name, err, out)
			}
			if strings.TrimSpace(string(out)) != "CHAIN_OK" {
				t.Fatalf("unexpected chain_probe output %q, want CHAIN_OK", string(out))
			}
		})
	}

	t.Run("reentrant_downstream_dlsym", func(t *testing.T) {
		reentC := filepath.Join(tmp, "reent_dlsym.c")
		const reentSrc = `
#define _GNU_SOURCE
#include <dlfcn.h>
#include <stdatomic.h>
#include <stdlib.h>
typedef void *(*dlsym_fn)(void *, const char *);
_Atomic int reent_hits = 0;
static _Thread_local int reent_depth = 0;
void *dlsym(void *handle, const char *name) {
    if (++reent_depth > 2) abort();
    atomic_fetch_add(&reent_hits, 1);
    dlsym_fn volatile top = &dlsym;
    void *res = top(handle, name);
    reent_depth--;
    return res;
}
`
		if err := os.WriteFile(reentC, []byte(reentSrc), 0o644); err != nil {
			t.Fatal(err)
		}
		reentSO := filepath.Join(tmp, "libreent_dlsym.so")
		if out, err := exec.Command(cc, "-std=gnu11", "-O2", "-Wall", "-Wextra", "-Werror", "-shared", "-fPIC", reentC, "-o", reentSO, "-ldl").CombinedOutput(); err != nil {
			t.Fatalf("compile libreent_dlsym.so failed: %v\n%s", err, out)
		}
		rpC := filepath.Join(tmp, "reent_probe.c")
		const rpSrc = `
#define _GNU_SOURCE
#include <dlfcn.h>
#include <stdatomic.h>
#include <stdio.h>
int main(int argc, char **argv) {
    if (argc != 2) return 2;
    void *h = dlopen(argv[1], RTLD_NOW | RTLD_LOCAL);
    if (!h) return 3;
    int (*oi)(void) = dlsym(h, "otherIfuncProbe");
    if (!oi || oi() != 202) return 6;
    _Atomic int *hits = dlsym(RTLD_DEFAULT, "reent_hits");
    if (!hits || atomic_load(hits) != 0) return 7;
    int (*nv)(int *) = dlsym(h, "ncclGetVersion");
    int v = 0;
    if (!nv || nv(&v) != 0 || v != 22105) return 4;
    if (atomic_load(hits) != 1) return 5;
    printf("REENT_OK\n");
    return 0;
}
`
		if err := os.WriteFile(rpC, []byte(rpSrc), 0o644); err != nil {
			t.Fatal(err)
		}
		rpBin := filepath.Join(tmp, "reent_probe")
		if out, err := exec.Command(cc, "-std=gnu11", "-O2", "-Wall", "-Wextra", "-Werror", rpC, "-o", rpBin, "-ldl").CombinedOutput(); err != nil {
			t.Fatalf("compile reent_probe failed: %v\n%s", err, out)
		}
		cmd := exec.Command(rpBin, ncclSO)
		cmd.Env = []string{
			"PATH=/usr/bin:/bin",
			"LD_PRELOAD=" + prodSO + ":" + reentSO,
		}
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("reent_probe failed: %v\n%s", err, out)
		}
		if strings.TrimSpace(string(out)) != "REENT_OK" {
			t.Fatalf("unexpected reent_probe output %q, want REENT_OK", string(out))
		}
	})
}
