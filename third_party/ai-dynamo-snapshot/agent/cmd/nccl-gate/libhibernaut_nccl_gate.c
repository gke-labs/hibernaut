// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#define _GNU_SOURCE

#include <dlfcn.h>
#include <errno.h>
#include <fcntl.h>
#include <link.h>
#include <linux/futex.h>
#include <pthread.h>
#include <sched.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <time.h>
#include <unistd.h>

/*
 * Build and ABI contract:
 * - Includes strictly standard C, POSIX, and Linux UAPI headers (no vendor GPU,
 *   CUDA, or NCCL headers, and no CUDA/NCCL DT_NEEDED entries); collective and
 *   stream symbols are resolved lazily via glibc dlsym (RTLD_NEXT / RTLD_NOLOAD)
 *   or cached from explicit-handle dlsym calls for RTLD_LOCAL loaders.
 * - Compiled with -std=gnu11 -O2 -D_FORTIFY_SOURCE=3 -Wall -Wextra -Werror
 *   -fPIC -fvisibility=hidden -shared -Wl,-Bsymbolic-functions and verified by
 *   cmd/cuinterpose/check-glibc.sh and check-local-binding.sh so imported glibc
 *   symbol versions stay <= GLIBC_2.34 (workload container floor: glibc 2.34,
 *   matching Ubuntu 22.04+ / Debian 12+ / RHEL 9+).
 */

#if defined(__has_attribute)
#  if __has_attribute(musttail)
#    define GATE_HAS_MUSTTAIL 1
#  endif
#endif
#ifndef GATE_HAS_MUSTTAIL
#  define GATE_HAS_MUSTTAIL 0
#  if !defined(__OPTIMIZE__)
#    error "dlsym requires musttail (GCC 15+ or clang 13+) or -O2 sibling tail-call optimization"
#  endif
#endif

#define HIBERNAUT_CMD_PAGE_SIZE 4096u
#define HIBERNAUT_CMD_MAGIC 0x474e4748u
#define HIBERNAUT_CMD_VERSION 1u

#define HIBERNAUT_STATUS_MAGIC 0x53474e48u
#define HIBERNAUT_STATUS_VERSION 1u

#define GATE_MODE_OPEN 0u
#define GATE_MODE_HOLD 1u
#define GATE_MODE_TARGET 2u

#define GATE_FLAG_NCCL_SEEN (1u << 0)
#define GATE_FLAG_CONCURRENT_LAUNCH (1u << 1)
#define GATE_FLAG_SYNC_UNAVAILABLE (1u << 2)
#define GATE_FLAG_SYNC_TIMEOUT (1u << 3)
#define GATE_FLAG_CMD_UNMAPPED (1u << 4)
#define GATE_FLAG_DEFAULT_STREAM_USED (1u << 5)
/* Bit 6 is agent-only (GateFlagSilentGPUVerified). */
#define GATE_FLAG_MULTI_PROVIDER (1u << 7)

#define DEFAULT_CMD_PATH "/hibernaut-gang/cmd"
#define ENV_CMD_PATH "HIBERNAUT_GANG_CMD_PATH"
#define ENV_SYNC_TIMEOUT_MS "HIBERNAUT_GANG_SYNC_TIMEOUT_MS"
#define DEFAULT_SYNC_TIMEOUT_MS 5000ll
#define MIN_SYNC_TIMEOUT_MS 10ll
#define MAX_SYNC_TIMEOUT_MS 60000ll
#define MAX_TRACKED_STREAMS 256u
#define CUDA_EVENT_DISABLE_TIMING 0x02u
#define CUDA_SUCCESS 0
#define CUDA_ERROR_INVALID_HANDLE 400
#define CUDA_ERROR_NOT_READY 600
#define NCCL_SUCCESS 0
#define NCCL_SYSTEM_ERROR 2
#define NCCL_IN_PROGRESS 7

typedef int ncclResult_t;
typedef int ncclDataType_t;
typedef int ncclRedOp_t;
typedef void *ncclComm_t;
typedef void *cudaStream_t;
typedef void *cudaEvent_t;

typedef struct {
	char internal[128];
} ncclUniqueId;

struct hibernaut_gate_cmd {
	uint32_t magic;
	uint32_t version;
	_Atomic uint32_t seq;
	_Atomic uint32_t mode;
	_Atomic uint64_t gen;
	_Atomic uint64_t target;
	_Atomic uint64_t flags;
};

struct hibernaut_gate_status_t {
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

_Static_assert(sizeof(struct hibernaut_gate_status_t) == 128, "status size must be 128");
_Static_assert(offsetof(struct hibernaut_gate_status_t, magic) == 0, "magic offset");
_Static_assert(offsetof(struct hibernaut_gate_status_t, version) == 4, "version offset");
_Static_assert(offsetof(struct hibernaut_gate_status_t, flags) == 8, "flags offset");
_Static_assert(offsetof(struct hibernaut_gate_status_t, waiting) == 12, "waiting offset");
_Static_assert(offsetof(struct hibernaut_gate_status_t, entered) == 16, "entered offset");
_Static_assert(offsetof(struct hibernaut_gate_status_t, issued) == 24, "issued offset");
_Static_assert(offsetof(struct hibernaut_gate_status_t, synced_at) == 32, "synced_at offset");
_Static_assert(offsetof(struct hibernaut_gate_status_t, parks) == 40, "parks offset");
_Static_assert(offsetof(struct hibernaut_gate_status_t, pid) == 48, "pid offset");
_Static_assert(offsetof(struct hibernaut_gate_status_t, stream_count) == 52, "stream_count offset");

_Static_assert(offsetof(struct hibernaut_gate_cmd, seq) == 8, "cmd seq offset");
_Static_assert(offsetof(struct hibernaut_gate_cmd, mode) == 12, "cmd mode offset");
_Static_assert(offsetof(struct hibernaut_gate_cmd, gen) == 16, "cmd gen offset");
_Static_assert(offsetof(struct hibernaut_gate_cmd, target) == 24, "cmd target offset");
_Static_assert(offsetof(struct hibernaut_gate_cmd, flags) == 32, "cmd flags offset");

/* Placed in .data via nonzero initializers so it stays in the file-backed rw-p VMA. */
__attribute__((visibility("default"), aligned(8)))
struct hibernaut_gate_status_t hibernaut_gate_status = {
	.magic = HIBERNAUT_STATUS_MAGIC,
	.version = HIBERNAUT_STATUS_VERSION,
	.flags = 0,
	.waiting = 0,
	.entered = 0,
	.issued = 0,
	.synced_at = 0,
	.parks = 0,
	.pid = 0,
	.stream_count = 0,
	.reserved = {0},
};

struct cmd_snapshot {
	uint32_t seq;
	uint32_t mode;
	uint64_t gen;
	uint64_t target;
	uint64_t flags;
};

static _Atomic(struct hibernaut_gate_cmd *) g_cmd = NULL;
static pthread_mutex_t g_cmd_mu = PTHREAD_MUTEX_INITIALIZER;
static _Atomic int g_cmd_state = 0; /* 0=uninit, 1=mapped, 2=failed */

static pthread_mutex_t g_stream_mu = PTHREAD_MUTEX_INITIALIZER;
static cudaStream_t g_streams[MAX_TRACKED_STREAMS];
static uint32_t g_stream_count = 0;
static _Atomic bool g_stream_overflow = false;

static pthread_mutex_t g_sync_mu = PTHREAD_MUTEX_INITIALIZER;
static bool g_has_sync_attempt = false;
static uint64_t g_last_sync_gen = 0;
static uint64_t g_last_sync_target = 0;

static __thread int tls_group_depth = 0;
static __thread int tls_enter_depth = 0;
static __thread bool tls_group_owns_gate = false;

static _Atomic int g_diag_unmapped_logged = 0;
static _Atomic int g_diag_concurrent_logged = 0;
static _Atomic int g_diag_multi_provider_logged = 0;

static void diag_append_str(char *buf, size_t cap, size_t *pos, const char *s) {
	while (*s != '\0' && *pos + 1 < cap) {
		buf[(*pos)++] = *s++;
	}
}

static void diag_append_u64(char *buf, size_t cap, size_t *pos, uint64_t v) {
	char tmp[24];
	size_t n = 0;
	do {
		tmp[n++] = (char)('0' + (v % 10u));
		v /= 10u;
	} while (v != 0u && n < sizeof(tmp));
	while (n > 0 && *pos + 1 < cap) {
		buf[(*pos)++] = tmp[--n];
	}
}

static void diag_append_i64(char *buf, size_t cap, size_t *pos, int64_t v) {
	uint64_t uv;
	if (v < 0) {
		diag_append_str(buf, cap, pos, "-");
		uv = (uint64_t)(-(v + 1)) + 1u;
	} else {
		uv = (uint64_t)v;
	}
	diag_append_u64(buf, cap, pos, uv);
}

static void log_cmd_unmapped_once(const char *step, int errnum) {
	if (atomic_exchange_explicit(&g_diag_unmapped_logged, 1, memory_order_relaxed) != 0) {
		return;
	}
	char buf[160];
	size_t pos = 0;
	diag_append_str(buf, sizeof(buf), &pos, "libhibernaut_nccl_gate: cmd_unmapped step=");
	diag_append_str(buf, sizeof(buf), &pos, step);
	diag_append_str(buf, sizeof(buf), &pos, " errno=");
	diag_append_i64(buf, sizeof(buf), &pos, errnum);
	diag_append_str(buf, sizeof(buf), &pos, "\n");
	(void)syscall(SYS_write, STDERR_FILENO, buf, pos); /* not a cancellation point */
}

__attribute__((noinline))
static void log_concurrent_once(uint64_t ticket, uint64_t iss) {
	if (atomic_exchange_explicit(&g_diag_concurrent_logged, 1, memory_order_relaxed) != 0) {
		return;
	}
	long tid = syscall(SYS_gettid);
	char buf[192];
	size_t pos = 0;
	diag_append_str(buf, sizeof(buf), &pos, "libhibernaut_nccl_gate: concurrent_launch tid=");
	diag_append_i64(buf, sizeof(buf), &pos, (int64_t)tid);
	diag_append_str(buf, sizeof(buf), &pos, " ticket=");
	diag_append_u64(buf, sizeof(buf), &pos, ticket);
	diag_append_str(buf, sizeof(buf), &pos, " issued=");
	diag_append_u64(buf, sizeof(buf), &pos, iss);
	diag_append_str(buf, sizeof(buf), &pos, "\n");
	(void)syscall(SYS_write, STDERR_FILENO, buf, pos); /* not a cancellation point */
}

static void set_flag(uint32_t bit);

static void mark_multi_provider(const char *reason, const char *symbol) {
	set_flag(GATE_FLAG_MULTI_PROVIDER);
	if (atomic_exchange_explicit(&g_diag_multi_provider_logged, 1, memory_order_relaxed) != 0) {
		return;
	}
	char buf[192];
	size_t pos = 0;
	diag_append_str(buf, sizeof(buf), &pos, "libhibernaut_nccl_gate: multi_provider reason=");
	diag_append_str(buf, sizeof(buf), &pos, reason != NULL ? reason : "unknown");
	if (symbol != NULL) {
		diag_append_str(buf, sizeof(buf), &pos, " symbol=");
		diag_append_str(buf, sizeof(buf), &pos, symbol);
	}
	diag_append_str(buf, sizeof(buf), &pos, "\n");
	(void)syscall(SYS_write, STDERR_FILENO, buf, pos); /* not a cancellation point */
}

/* Non-preemptible address inside the gate, used for every self-identity check. */
static void gate_anchor(void) {
}

static void *self_base_addr(void) {
	Dl_info info;
	if (dladdr((void *)&gate_anchor, &info) != 0) {
		return info.dli_fbase;
	}
	return NULL;
}

static bool is_self_symbol(void *sym) {
	if (sym == NULL) {
		return false;
	}
	void *self = self_base_addr();
	if (self == NULL) {
		return false;
	}
	Dl_info info;
	if (dladdr(sym, &info) != 0 && info.dli_fbase == self) {
		return true;
	}
	return false;
}

typedef void *(*gate_dlsym_fn)(void *, const char *);
static _Atomic(gate_dlsym_fn) g_glibc_dlsym = NULL;
static _Atomic(gate_dlsym_fn) g_next_dlsym = NULL;
static __thread bool tls_in_dlsym = false;

/*
 * Resolve glibc's own dlsym without holding any mutex: dlvsym may run while
 * another thread or constructor holds glibc's loader lock, so concurrent
 * first-use lookups resolve independently.
 */
__attribute__((noinline))
static gate_dlsym_fn gate_glibc_dlsym(void) {
	gate_dlsym_fn fn = atomic_load_explicit(&g_glibc_dlsym, memory_order_acquire);
	if (fn != NULL) {
		return fn;
	}
	static const char *const versions[] = {
		"GLIBC_2.34",
		"GLIBC_2.2.5",
		"GLIBC_2.17",
	};
	for (size_t i = 0; i < sizeof(versions) / sizeof(versions[0]); i++) {
		fn = (gate_dlsym_fn)dlvsym(RTLD_NEXT, "dlsym", versions[i]);
		if (fn != NULL) {
			if (i > 0) {
				(void)dlerror();
			}
			atomic_store_explicit(&g_glibc_dlsym, fn, memory_order_release);
			return fn;
		}
	}
	return NULL;
}

static void *gate_raw_dlsym(void *handle, const char *symbol) {
	gate_dlsym_fn fn = gate_glibc_dlsym();
	return fn != NULL ? fn(handle, symbol) : NULL;
}

/*
 * Resolve the next dlsym in LD_PRELOAD order (including unversioned shims that
 * dlvsym with an explicit GLIBC_* version skips), falling back to glibc's dlsym.
 */
static gate_dlsym_fn gate_next_dlsym(void) {
	gate_dlsym_fn fn = atomic_load_explicit(&g_next_dlsym, memory_order_acquire);
	if (fn != NULL) {
		return fn;
	}
	gate_dlsym_fn raw = gate_glibc_dlsym();
	if (raw == NULL) {
		return NULL;
	}
	gate_dlsym_fn next = (gate_dlsym_fn)raw(RTLD_NEXT, "dlsym");
	if (next == NULL) {
		(void)dlerror();
		next = raw;
	} else if (is_self_symbol((void *)next)) {
		next = raw;
	}
	atomic_store_explicit(&g_next_dlsym, next, memory_order_release);
	return next;
}

#define PHDR_MAX_CANDIDATES 64u
#define PHDR_NAME_BUF_SIZE 16384u
#define PHDR_MAX_PASSES 4u

/*
 * glibc fork() leaves the dl_iterate_phdr lock held in the child when another
 * thread is inside a walk. fork_prepare holds g_walk_mu, so no new gate walk can
 * start, and waits for the active ones. Every 2 ms it lets new walks in for 1 ms:
 * one may run inside a foreign dl_iterate_phdr callback that an active walk is
 * waiting for. After about 1 s it forks anyway. No gate mutex is ever held
 * during a dl_iterate_phdr call: while g_walk_fork_owner is true, the forking
 * thread returns from gate_iterate_phdr without walking or touching g_walk_mu
 * (avoiding both self-deadlock and a lock cycle against a foreign
 * dl_iterate_phdr callback waiting on g_walk_mu).
 * Residual limits:
 *   (1) If a foreign thread is inside its own dl_iterate_phdr at fork(), the
 *       child can still inherit glibc's loader lock (same as without the gate).
 *   (2) fork() can deadlock in the parent if a pthread_atfork handler
 *       registered before the gate calls the dynamic loader while another
 *       thread is inside dlopen or dlclose and its constructor or destructor
 *       makes a gated call (avoid loader calls in early fork handlers during
 *       NCCL plugin initialization).
 *   (3) A direct or dlsym-resolved gated nccl* call from such an early fork
 *       handler returns ncclSystemError (NCCL_SYSTEM_ERROR, 2) without
 *       touching gate counters, TLS depth, or mutexes.
 */
#define FORK_POLL_NS 50000l
#define FORK_CLOSED_POLLS 40
#define FORK_OPEN_NS 1000000l
#define FORK_MAX_ROUNDS 200
static pthread_mutex_t g_walk_mu = PTHREAD_MUTEX_INITIALIZER;
static _Atomic uint32_t g_walk_active = 0;
static _Thread_local bool g_walk_fork_owner = false;

static void gate_iterate_phdr(int (*cb)(struct dl_phdr_info *, size_t, void *), void *data) {
	if (g_walk_fork_owner) {
		/*
		 * The forking thread already holds g_walk_mu from fork_prepare. Never
		 * call dl_iterate_phdr or touch g_walk_mu here, so no gate mutex is
		 * ever held across glibc's walk lock.
		 */
		return;
	}
	pthread_mutex_lock(&g_walk_mu);
	atomic_fetch_add(&g_walk_active, 1);
	pthread_mutex_unlock(&g_walk_mu);
	dl_iterate_phdr(cb, data);
	atomic_fetch_sub(&g_walk_active, 1);
}

struct phdr_lookup_ctx {
	const char *substring;
	bool match_soname; /* also match DT_SONAME, for providers loaded from an aliased path */
	void *self_base;
	size_t skip;
	size_t seen;
	size_t count;
	size_t used;
	bool more;
	bool truncated;
	size_t offsets[PHDR_MAX_CANDIDATES];
	char buf[PHDR_NAME_BUF_SIZE];
};

/* True when [addr, addr + len) lies inside one readable PT_LOAD of this object. */
static bool phdr_range_readable(const struct dl_phdr_info *info, uintptr_t addr, size_t len) {
	if (info->dlpi_phdr == NULL || len == 0 || len > UINTPTR_MAX - addr) {
		return false;
	}
	for (ElfW(Half) i = 0; i < info->dlpi_phnum; i++) {
		const ElfW(Phdr) *ph = &info->dlpi_phdr[i];
		if (ph->p_type != PT_LOAD || (ph->p_flags & PF_R) == 0 || len > ph->p_memsz) {
			continue;
		}
		uintptr_t lo = (uintptr_t)(info->dlpi_addr + ph->p_vaddr);
		if (addr >= lo && addr - lo <= ph->p_memsz - len) {
			return true;
		}
	}
	return false;
}

/*
 * Reads DT_SONAME from the mapped dynamic section into *out (NULL when absent);
 * makes no loader calls. glibc rewrites DT_STRTAB to an absolute address except
 * where the dynamic section is read-only (the vDSO), so accept whichever single
 * form lies inside a readable PT_LOAD and reject two distinct valid matches.
 * dlpi_addr may wrap for an object loaded below its link address, so the range
 * check, not an overflow check, guards every read. Returns false on malformed
 * metadata.
 */
static bool phdr_soname(const struct dl_phdr_info *info, const char **out) {
	const ElfW(Dyn) *dyn = NULL;
	size_t n = 0;
	*out = NULL;
	if (info->dlpi_phdr == NULL) {
		return info->dlpi_phnum == 0;
	}
	for (ElfW(Half) i = 0; i < info->dlpi_phnum; i++) {
		const ElfW(Phdr) *ph = &info->dlpi_phdr[i];
		if (ph->p_type == PT_DYNAMIC) {
			uintptr_t at = (uintptr_t)(info->dlpi_addr + ph->p_vaddr);
			if (at % _Alignof(ElfW(Dyn)) != 0 || !phdr_range_readable(info, at, ph->p_memsz)) {
				return false;
			}
			dyn = (const ElfW(Dyn) *)at;
			n = ph->p_memsz / sizeof(ElfW(Dyn));
			break;
		}
	}
	if (dyn == NULL) {
		return true;
	}
	uintptr_t strtab = 0;
	size_t strsz = 0;
	size_t off = 0;
	bool have_soname = false;
	size_t i = 0;
	for (; i < n && dyn[i].d_tag != DT_NULL; i++) {
		if (dyn[i].d_tag == DT_STRTAB) {
			strtab = (uintptr_t)dyn[i].d_un.d_ptr;
		} else if (dyn[i].d_tag == DT_STRSZ) {
			strsz = (size_t)dyn[i].d_un.d_val;
		} else if (dyn[i].d_tag == DT_SONAME) {
			off = (size_t)dyn[i].d_un.d_val;
			have_soname = true;
		}
	}
	if (i == n) {
		return false; /* no DT_NULL */
	}
	if (!have_soname) {
		return true;
	}
	if (strtab == 0 || off >= strsz) {
		return false;
	}
	uintptr_t rel_strtab = strtab + (uintptr_t)info->dlpi_addr;
	bool abs_ok = phdr_range_readable(info, strtab, strsz);
	bool rel_ok = rel_strtab != strtab && phdr_range_readable(info, rel_strtab, strsz);
	if (abs_ok == rel_ok) {
		return false; /* neither form is readable, or both distinct forms match */
	}
	if (rel_ok) {
		strtab = rel_strtab;
	}
	const char *name = (const char *)(strtab + off);
	if (memchr(name, '\0', strsz - off) == NULL) {
		return false;
	}
	*out = name;
	return true;
}

static bool phdr_matches(struct phdr_lookup_ctx *ctx, const struct dl_phdr_info *info) {
	bool path_match = strstr(info->dlpi_name, ctx->substring) != NULL;
	if (!ctx->match_soname) {
		return path_match;
	}
	const char *soname = NULL;
	if (!phdr_soname(info, &soname)) {
		ctx->truncated = true; /* cannot rule this object out: fail closed */
		return false;
	}
	return path_match || (soname != NULL && strstr(soname, ctx->substring) != NULL);
}

/*
 * Only copy matching dlpi_name strings while inside dl_iterate_phdr.
 * Calling dlopen/dlsym/dlclose/dladdr here inverts glibc's dl_load_lock vs
 * dl_load_write_lock ordering against concurrent dlopen calls.
 */
static int phdr_lookup_cb(struct dl_phdr_info *info, size_t size, void *data) {
	(void)size;
	struct phdr_lookup_ctx *ctx = (struct phdr_lookup_ctx *)data;
	if (info->dlpi_name == NULL || info->dlpi_name[0] == '\0') {
		return 0;
	}
	if ((void *)info->dlpi_addr == ctx->self_base) {
		return 0;
	}
	if (!phdr_matches(ctx, info)) {
		return 0;
	}
	if (ctx->seen < ctx->skip) {
		ctx->seen++;
		return 0;
	}
	size_t len = strlen(info->dlpi_name);
	if (len + 1u > sizeof(ctx->buf)) {
		ctx->truncated = true;
		ctx->seen++;
		return 0;
	}
	if (ctx->count >= PHDR_MAX_CANDIDATES || len + 1u > sizeof(ctx->buf) - ctx->used) {
		ctx->more = true;
		return 1;
	}
	ctx->offsets[ctx->count++] = ctx->used;
	memcpy(ctx->buf + ctx->used, info->dlpi_name, len + 1u);
	ctx->used += len + 1u;
	ctx->seen++;
	return 0;
}

static void phdr_lookup_begin(struct phdr_lookup_ctx *ctx, const char *substring, bool match_soname,
			      void *self_base, size_t skip) {
	ctx->substring = substring;
	ctx->match_soname = match_soname;
	ctx->self_base = self_base;
	ctx->skip = skip;
	ctx->seen = 0;
	ctx->count = 0;
	ctx->used = 0;
	ctx->more = false;
	ctx->truncated = g_walk_fork_owner;
	gate_iterate_phdr(phdr_lookup_cb, ctx);
}

struct phdr_order_ctx {
	ElfW(Addr) self_addr;
	ElfW(Addr) target_addr;
	bool seen_self;
	bool target_before_or_eq_self;
};

static bool phdr_contains_addr(const struct dl_phdr_info *info, ElfW(Addr) addr) {
	for (ElfW(Half) i = 0; i < info->dlpi_phnum; i++) {
		const ElfW(Phdr) *ph = &info->dlpi_phdr[i];
		if (ph->p_type != PT_LOAD || ph->p_memsz == 0) {
			continue;
		}
		ElfW(Addr) start = info->dlpi_addr + ph->p_vaddr;
		if (addr >= start && (addr - start) < ph->p_memsz) {
			return true;
		}
	}
	return false;
}

/*
 * Check whether target_addr precedes (or belongs to) the gate in LM_ID_BASE load
 * order, stopping at the gate itself. Uses glibc's dl_iterate_phdr lock instead
 * of walking link_map->l_prev unlocked, and makes no loader calls inside the
 * callback.
 */
static int phdr_order_cb(struct dl_phdr_info *info, size_t size, void *data) {
	(void)size;
	struct phdr_order_ctx *ctx = (struct phdr_order_ctx *)data;
	if (phdr_contains_addr(info, ctx->self_addr)) {
		ctx->seen_self = true;
		if (phdr_contains_addr(info, ctx->target_addr)) {
			ctx->target_before_or_eq_self = true;
		}
		return 1;
	}
	if (phdr_contains_addr(info, ctx->target_addr)) {
		ctx->target_before_or_eq_self = true;
		return 1;
	}
	return 0;
}

static bool is_provider_after_gate(const void *target_addr) {
	struct phdr_order_ctx ctx = {
		.self_addr = (ElfW(Addr))(uintptr_t)&gate_anchor,
		.target_addr = (ElfW(Addr))(uintptr_t)target_addr,
		.seen_self = false,
		.target_before_or_eq_self = false,
	};
	gate_iterate_phdr(phdr_order_cb, &ctx);
	return ctx.seen_self && !ctx.target_before_or_eq_self;
}

static bool is_undef_symbol(const void *addr) {
	Dl_info info;
	void *sym_extra = NULL;
	if (dladdr1(addr, &info, &sym_extra, RTLD_DL_SYMENT) == 0) {
		return false;
	}
	const ElfW(Sym) *sym = (const ElfW(Sym) *)sym_extra;
	return sym != NULL && sym->st_shndx == SHN_UNDEF;
}

static bool is_verified_retained_provider(const struct link_map *provider);

static bool inspect_nccl_candidate(const void *real, struct link_map **out_provider) {
	if (real == NULL) {
		return false;
	}
	Dl_info info;
	void *map_extra = NULL;
	if (dladdr1(real, &info, &map_extra, RTLD_DL_LINKMAP) == 0 || map_extra == NULL) {
		return false;
	}
	struct link_map *provider = (struct link_map *)map_extra;
	if (provider->l_name == NULL || provider->l_name[0] == '\0') {
		return false;
	}
	void *sym_extra = NULL;
	if (dladdr1(real, &info, &sym_extra, RTLD_DL_SYMENT) == 0) {
		return false;
	}
	const ElfW(Sym) *sym = (const ElfW(Sym) *)sym_extra;
	if (sym != NULL && sym->st_shndx == SHN_UNDEF) {
		return false;
	}
	if (!is_verified_retained_provider(provider)) {
		if (g_walk_fork_owner || !is_provider_after_gate(real)) {
			return false;
		}
	}
	if (out_provider != NULL) {
		*out_provider = provider;
	}
	return true;
}

#define MAX_RETAINED_NCCL_MAPS 8u
static _Atomic(void *) g_retained_nccl_maps[MAX_RETAINED_NCCL_MAPS];

/*
 * Retain a verified reference to the exact DSO backing a cached NCCL symbol so
 * a later caller dlclose cannot invalidate the cached pointer. Uses a fixed
 * lock-free array (no heap allocation, no mutexes) to remain fork-safe and
 * avoid lock-order inversions against glibc's loader lock.
 */
static bool retain_nccl_provider(const void *real, const struct link_map *provider) {
	if (real == NULL || provider == NULL ||
	    provider->l_name == NULL || provider->l_name[0] == '\0') {
		return false;
	}
	if (is_verified_retained_provider(provider)) {
		return true;
	}
	if (g_walk_fork_owner) {
		return false;
	}
	Dl_info info;
	void *extra = NULL;
	if (dladdr1(real, &info, &extra, RTLD_DL_LINKMAP) == 0 ||
	    (const struct link_map *)extra != provider ||
	    info.dli_fname == NULL || info.dli_fname[0] == '\0') {
		return false;
	}
	void *retained = dlopen(info.dli_fname, RTLD_NOLOAD | RTLD_LAZY | RTLD_LOCAL);
	if (retained == NULL) {
		(void)dlerror();
		return false;
	}
	struct link_map *rmap = NULL;
	if (dlinfo(retained, RTLD_DI_LINKMAP, &rmap) != 0 || rmap != provider) {
		(void)dlerror();
		dlclose(retained);
		return false;
	}
	for (size_t i = 0; i < MAX_RETAINED_NCCL_MAPS; i++) {
		void *cur = atomic_load_explicit(&g_retained_nccl_maps[i], memory_order_acquire);
		if (cur == (const void *)provider) {
			dlclose(retained);
			return true;
		}
		if (cur == NULL) {
			void *expected = NULL;
			if (atomic_compare_exchange_strong_explicit(
				    &g_retained_nccl_maps[i], &expected, (void *)(uintptr_t)provider,
				    memory_order_acq_rel, memory_order_acquire)) {
				return true;
			}
			if (expected == (const void *)provider) {
				dlclose(retained);
				return true;
			}
		}
	}
	void *pinned = dlopen(info.dli_fname, RTLD_NOLOAD | RTLD_LAZY | RTLD_LOCAL | RTLD_NODELETE);
	if (pinned != NULL) {
		struct link_map *pmap = NULL;
		if (dlinfo(pinned, RTLD_DI_LINKMAP, &pmap) == 0 && pmap == provider) {
			dlclose(pinned);
			dlclose(retained);
			return true;
		}
		(void)dlerror();
		dlclose(pinned);
	} else {
		(void)dlerror();
	}
	/* Keep the verified retained handle open on overflow when NODELETE fails. */
	return true;
}

static bool accept_lazy_candidate(void *sym) {
	return sym != NULL && !is_self_symbol(sym) && !is_undef_symbol(sym);
}

static void *resolve_symbol_lazy(const char *symbol, const char *const *sonames, const char *substring) {
	bool saved_in_dlsym = tls_in_dlsym;
	tls_in_dlsym = true;
	void *found = NULL;
	/* Step 1: RTLD_NEXT */
	void *sym = gate_raw_dlsym(RTLD_NEXT, symbol);
	if (accept_lazy_candidate(sym)) {
		found = sym;
		goto out;
	}
	/* Step 2: dlopen(soname, RTLD_NOLOAD | RTLD_LAZY); validate before dlclose. */
	for (size_t i = 0; sonames != NULL && sonames[i] != NULL; i++) {
		void *handle = dlopen(sonames[i], RTLD_NOLOAD | RTLD_LAZY | RTLD_LOCAL);
		if (handle == NULL) {
			continue;
		}
		sym = gate_raw_dlsym(handle, symbol);
		bool ok = accept_lazy_candidate(sym);
		dlclose(handle);
		if (ok) {
			found = sym;
			goto out;
		}
	}
	/* Step 3: dl_iterate_phdr substring match (probe candidates after callback returns). */
	if (substring != NULL) {
		void *self_base = self_base_addr();
		size_t skip = 0;
		for (unsigned int pass = 0; pass < PHDR_MAX_PASSES; pass++) {
			struct phdr_lookup_ctx ctx;
			phdr_lookup_begin(&ctx, substring, false, self_base, skip);
			for (size_t i = 0; i < ctx.count; i++) {
				void *handle = dlopen(ctx.buf + ctx.offsets[i], RTLD_NOLOAD | RTLD_LAZY | RTLD_LOCAL);
				if (handle == NULL) {
					continue;
				}
				sym = gate_raw_dlsym(handle, symbol);
				bool ok = accept_lazy_candidate(sym);
				dlclose(handle);
				if (ok) {
					found = sym;
					goto out;
				}
			}
			if (!ctx.more || ctx.seen <= skip) {
				break;
			}
			skip = ctx.seen;
		}
	}
out:
	tls_in_dlsym = saved_in_dlsym;
	return found;
}

static const char *const kNCCLSonames[] = {
	"libnccl.so.2",
	"libnccl.so",
	NULL,
};

static const char *const kCUDARTSonames[] = {
	"libcudart.so.12",
	"libcudart.so.13",
	"libcudart.so.11.0",
	"libcudart.so",
	NULL,
};

/*
 * Keep PLT (exported nccl*) and explicit-handle (static dlsym_nccl*) provider
 * identities and caches separate so neither path can redirect the other. Any
 * divergence between providers sets sticky GATE_FLAG_MULTI_PROVIDER.
 */
static _Atomic(struct link_map *) g_plt_provider_map = NULL;
static _Atomic(struct link_map *) g_dlsym_provider_map = NULL;

/*
 * True when provider was already verified after-gate and permanently retained
 * (either pinned in a provider map or recorded in g_retained_nccl_maps).
 */
static bool is_verified_retained_provider(const struct link_map *provider) {
	if (provider == NULL) {
		return false;
	}
	if (atomic_load_explicit(&g_plt_provider_map, memory_order_acquire) == provider ||
	    atomic_load_explicit(&g_dlsym_provider_map, memory_order_acquire) == provider) {
		return true;
	}
	for (size_t i = 0; i < MAX_RETAINED_NCCL_MAPS; i++) {
		if (atomic_load_explicit(&g_retained_nccl_maps[i], memory_order_acquire) == (const void *)provider) {
			return true;
		}
	}
	return false;
}

/*
 * Decided once by the first successful global or caller-scoped PLT resolution.
 * GLOBAL: a retained global-scope provider owns the pin and real_nccl* serves
 * every caller. SCOPED: a caller was bound to its own DT_NEEDED provider first,
 * so a libnccl that becomes RTLD_GLOBAL later must not rebind callers whose
 * ncclComm_t handles belong to the provider they started with.
 */
enum { PLT_MODE_UNSET = 0, PLT_MODE_GLOBAL = 1, PLT_MODE_SCOPED = 2 };
static _Atomic int g_plt_mode = PLT_MODE_UNSET;

/*
 * Per-thread, per-symbol cache for RTLD_LOCAL providers. A caller-scoped entry
 * stays valid until an object is unloaded (dlpi_subs), so a concurrent dlopen
 * running a long constructor does not stall a collective. An unscoped fallback
 * entry also requires unchanged dlpi_adds, clear GATE_FLAG_MULTI_PROVIDER, and
 * g_dlsym_provider_map in {NULL, provider}.
 */
#define PLT_SLOTS 2u
struct plt_slot {
	uintptr_t lo;
	uintptr_t hi;
	unsigned long long adds;
	unsigned long long subs;
	struct link_map *provider;
	void *fn;
	bool scoped;
};

struct loader_counts {
	unsigned long long adds;
	unsigned long long subs;
	bool valid;
};

static int loader_counts_cb(struct dl_phdr_info *info, size_t size, void *data) {
	struct loader_counts *n = (struct loader_counts *)data;
	if (size >= offsetof(struct dl_phdr_info, dlpi_subs) + sizeof(info->dlpi_subs)) {
		n->adds = info->dlpi_adds;
		n->subs = info->dlpi_subs;
		n->valid = true;
	}
	return 1;
}

static bool gate_is_multi_provider(void) {
	return (atomic_load_explicit(&hibernaut_gate_status.flags, memory_order_acquire) &
		GATE_FLAG_MULTI_PROVIDER) != 0u;
}

static void *plt_slot_lookup(const struct plt_slot *slots, uintptr_t caller, const struct loader_counts *now) {
	if (!now->valid || caller == 0) {
		return NULL;
	}
	for (size_t i = 0; i < PLT_SLOTS; i++) {
		const struct plt_slot *s = &slots[i];
		if (s->fn == NULL || caller < s->lo || caller >= s->hi || s->subs != now->subs) {
			continue;
		}
		if (s->scoped) {
			return s->fn;
		}
		if (s->adds == now->adds && !gate_is_multi_provider()) {
			struct link_map *dprov = atomic_load_explicit(&g_dlsym_provider_map, memory_order_acquire);
			if (dprov == NULL || dprov == s->provider) {
				return s->fn;
			}
		}
	}
	return NULL;
}

static void plt_slot_store(struct plt_slot *slots, uintptr_t caller, const struct plt_slot *entry) {
	for (size_t i = 0; i < PLT_SLOTS; i++) {
		if (slots[i].fn != NULL && caller >= slots[i].lo && caller < slots[i].hi) {
			slots[i] = *entry;
			return;
		}
	}
	for (size_t i = PLT_SLOTS - 1u; i > 0; i--) {
		slots[i] = slots[i - 1u];
	}
	slots[0] = *entry;
}

struct phdr_caller_ctx {
	uintptr_t addr;
	uintptr_t lo;
	uintptr_t hi;
	bool found;
};

/* Finds the PT_LOAD segment containing addr; makes no loader calls inside the callback. */
static int phdr_caller_cb(struct dl_phdr_info *info, size_t size, void *data) {
	(void)size;
	struct phdr_caller_ctx *ctx = (struct phdr_caller_ctx *)data;
	for (ElfW(Half) i = 0; i < info->dlpi_phnum; i++) {
		const ElfW(Phdr) *ph = &info->dlpi_phdr[i];
		if (ph->p_type != PT_LOAD || ph->p_memsz == 0) {
			continue;
		}
		uintptr_t lo = (uintptr_t)(info->dlpi_addr + ph->p_vaddr);
		if (ctx->addr < lo || ctx->addr - lo >= ph->p_memsz) {
			continue;
		}
		ctx->lo = lo;
		ctx->hi = lo + (uintptr_t)ph->p_memsz;
		ctx->found = true;
		return 1;
	}
	return 0;
}

struct nccl_pick {
	void *sym;
	struct link_map *provider;
	void *handle; /* owned temporary reference keeping provider mapped */
	bool ambiguous;
	bool saw_match;
};

enum caller_scope {
	CALLER_UNSCOPED,     /* no named DSO at this address, or it has no NCCL provider of its own */
	CALLER_RESOLVED,     /* pick holds the caller's own DT_NEEDED provider */
	CALLER_UNVERIFIABLE, /* named DSO whose dependency scope could not be inspected */
};

/*
 * Resolve symbol within the calling DSO's own DT_NEEDED dependency scope.
 * CALLER_RESOLVED leaves pick->handle owned on a verified post-gate candidate;
 * NULL, self, SHN_UNDEF, and pre-gate results are CALLER_UNSCOPED.
 */
static enum caller_scope nccl_resolve_caller_scope(const void *ret_addr, const char *symbol, struct nccl_pick *pick) {
	if (ret_addr == NULL) {
		return CALLER_UNSCOPED;
	}
	Dl_info cinfo;
	void *cmap_extra = NULL;
	if (dladdr1(ret_addr, &cinfo, &cmap_extra, RTLD_DL_LINKMAP) == 0 || cmap_extra == NULL) {
		return CALLER_UNSCOPED;
	}
	struct link_map *cmap = (struct link_map *)cmap_extra;
	if (cmap->l_name == NULL || cmap->l_name[0] == '\0') {
		return CALLER_UNSCOPED;
	}
	void *ch = dlopen(cmap->l_name, RTLD_NOLOAD | RTLD_LAZY | RTLD_LOCAL);
	if (ch == NULL) {
		(void)dlerror();
		return CALLER_UNVERIFIABLE;
	}
	struct link_map *hmap = NULL;
	Lmid_t lmid = LM_ID_BASE;
	if (dlinfo(ch, RTLD_DI_LINKMAP, &hmap) != 0 || hmap != cmap ||
	    dlinfo(ch, RTLD_DI_LMID, &lmid) != 0 || lmid != LM_ID_BASE) {
		(void)dlerror();
		dlclose(ch);
		return CALLER_UNVERIFIABLE;
	}
	void *sym = gate_raw_dlsym(ch, symbol);
	struct link_map *provider = NULL;
	if (sym == NULL || is_self_symbol(sym) || !inspect_nccl_candidate(sym, &provider)) {
		(void)dlerror();
		dlclose(ch);
		return CALLER_UNSCOPED;
	}
	pick->sym = sym;
	pick->provider = provider;
	pick->handle = ch;
	return CALLER_RESOLVED;
}

static bool nccl_pick_consider(const char *path, const char *symbol, struct nccl_pick *pick) {
	void *handle = dlopen(path, RTLD_NOLOAD | RTLD_LAZY | RTLD_LOCAL);
	if (handle == NULL) {
		(void)dlerror();
		return false;
	}
	pick->saw_match = true;
	void *sym = gate_raw_dlsym(handle, symbol);
	struct link_map *provider = NULL;
	if (sym == NULL || is_self_symbol(sym) || !inspect_nccl_candidate(sym, &provider)) {
		(void)dlerror();
		dlclose(handle);
		return true;
	}
	if (pick->sym != NULL) {
		if (pick->provider != provider) {
			pick->ambiguous = true;
		}
		dlclose(handle);
		return true;
	}
	pick->sym = sym;
	pick->provider = provider;
	pick->handle = handle;
	return true;
}

/*
 * Unscoped fallback across all soname and libnccl.so matches (by path or
 * DT_SONAME). Kept out of line so its 16 KiB name buffer stays off other paths.
 */
__attribute__((noinline))
static void nccl_pick_unscoped(const char *name, struct nccl_pick *pick) {
	for (size_t i = 0; kNCCLSonames[i] != NULL; i++) {
		(void)nccl_pick_consider(kNCCLSonames[i], name, pick);
	}
	void *self_base = self_base_addr();
	size_t skip = 0;
	for (unsigned int pass = 0; pass < PHDR_MAX_PASSES; pass++) {
		struct phdr_lookup_ctx ctx;
		phdr_lookup_begin(&ctx, "libnccl.so", true, self_base, skip);
		if (ctx.count > 0 || ctx.truncated || ctx.more) {
			pick->saw_match = true;
		}
		if (ctx.truncated) {
			pick->ambiguous = true;
		}
		for (size_t i = 0; i < ctx.count; i++) {
			if (!nccl_pick_consider(ctx.buf + ctx.offsets[i], name, pick)) {
				pick->ambiguous = true; /* loaded but unverifiable */
			}
		}
		if (!ctx.more) {
			break;
		}
		if (ctx.seen <= skip || pass + 1u == PHDR_MAX_PASSES) {
			pick->ambiguous = true;
			break;
		}
		skip = ctx.seen;
	}
	if (pick->sym != NULL && !pick->ambiguous) {
		struct link_map *pre_plt = atomic_load_explicit(&g_plt_provider_map, memory_order_seq_cst);
		struct link_map *pre_dlsym = atomic_load_explicit(&g_dlsym_provider_map, memory_order_seq_cst);
		if ((pre_plt != NULL && pre_plt != pick->provider) ||
		    (pre_dlsym != NULL && pre_dlsym != pick->provider)) {
			pick->ambiguous = true;
		}
	}
}

/*
 * Resolve a direct (PLT) call:
 *   1. Global scope (RTLD_NEXT); the only source cached in unqualified real_nccl*.
 *   2. Calling object's own DT_NEEDED scope (identified by return address). Tried
 *      before step 1 once any caller has been bound this way (PLT_MODE_SCOPED).
 *   3. Unscoped fallback (main, tail-call, sibling, or pre-gate forwarder):
 *      accept only a single distinct RTLD_LOCAL libnccl agreeing with both
 *      pinned provider maps, or (with zero soname/libnccl.so matches) a single
 *      adopted custom-named explicit provider. Never guess between two locals.
 * A named caller whose scope cannot be inspected fails closed.
 *
 * Residual LD_PRELOAD limits (would require LD_AUDIT): a tail-call hides the
 * immediate caller (so a visible caller needing a different provider can pick
 * its own), a sibling DSO without its own DT_NEEDED is treated as unscoped,
 * and RTLD_DEEPBIND bypasses standard preload ordering. In addition, under the
 * first-gated-binding g_plt_mode policy: (1) a library loaded RTLD_GLOBAL
 * between dlopen(pluginA, RTLD_NOW|RTLD_LOCAL) and the first gated call wins
 * gated calls (even if pluginA already bound ungated symbols to its local
 * library); (2) once PLT_MODE_SCOPED, a newly loaded plugin C after a late
 * RTLD_GLOBAL B still prefers C's own DT_NEEDED (flagging
 * GATE_FLAG_MULTI_PROVIDER, bit 7, if distinct from the pinned provider); and
 * (3) an unscoped caller served by step 3 moves to a libnccl loaded RTLD_GLOBAL
 * later (flagging bit 7), except when the current thread's unscoped TLS slot
 * still records that caller using a different provider for the same symbol
 * (which fails closed to NULL with bit 7 set, including when an unloaded
 * unscoped caller's address range is reused by a new DSO in a multi-provider
 * process; a new thread, different symbol, or evicted slot still moves to the
 * global provider).
 */
__attribute__((noinline))
static void *resolve_nccl_slow(_Atomic(void *) *cache, _Atomic(void *) *dlsym_cache, struct plt_slot *slots,
			       const char *name, const void *ret_addr, struct loader_counts now) {
	uintptr_t caller = (uintptr_t)ret_addr;
	struct phdr_caller_ctx who;
	struct nccl_pick pick;
	bool global;
	bool scoped; /* target proven by global scope or caller's own DT_NEEDED scope */
	bool unscoped_blocked;
	enum caller_scope cs;
retry:
	who = (struct phdr_caller_ctx){.addr = caller, .lo = 0, .hi = 0, .found = false};
	pick = (struct nccl_pick){0};
	global = false;
	scoped = false;
	unscoped_blocked = false;
	cs = CALLER_UNSCOPED;
	int mode = atomic_load_explicit(&g_plt_mode, memory_order_acquire);
	bool saved_in_dlsym = tls_in_dlsym;
	tls_in_dlsym = true;

	if (mode == PLT_MODE_SCOPED && caller != 0) {
		cs = nccl_resolve_caller_scope(ret_addr, name, &pick);
	}
	if (cs == CALLER_UNSCOPED) {
		/* Step 1: global RTLD_NEXT. */
		void *next = gate_raw_dlsym(RTLD_NEXT, name);
		if (next != NULL && !is_self_symbol(next) && inspect_nccl_candidate(next, &pick.provider)) {
			pick.sym = next;
			global = true;
			scoped = true;
		} else if (mode != PLT_MODE_SCOPED && caller != 0) {
			/* Step 2: caller DT_NEEDED scope. */
			cs = nccl_resolve_caller_scope(ret_addr, name, &pick);
		}
	}
	if (cs == CALLER_RESOLVED) {
		scoped = true;
	} else if (cs == CALLER_UNVERIFIABLE) {
		pick.ambiguous = true;
	}
	if (caller != 0 && !global && cs != CALLER_UNVERIFIABLE) {
		gate_iterate_phdr(phdr_caller_cb, &who); /* no loader calls in cb */
	}
	/* Step 3: unscoped fallback. */
	if (!scoped && cs == CALLER_UNSCOPED) {
		if (gate_is_multi_provider()) {
			unscoped_blocked = true;
		} else {
			nccl_pick_unscoped(name, &pick);
		}
	}

	/* Retain while pick.handle still keeps the provider mapped, then drop the temporary ref. */
	bool retained = pick.sym != NULL && !pick.ambiguous && retain_nccl_provider(pick.sym, pick.provider);
	if (pick.handle != NULL) {
		dlclose(pick.handle);
		pick.handle = NULL;
	}
	(void)dlerror();
	tls_in_dlsym = saved_in_dlsym;

	if (cs == CALLER_UNVERIFIABLE) {
		mark_multi_provider("plt_caller_unverifiable", name);
		return NULL;
	}
	if (unscoped_blocked) {
		return NULL;
	}
	if (pick.ambiguous) {
		mark_multi_provider("ambiguous_plt_caller", name);
		return NULL;
	}
	if (pick.sym == NULL) {
		/*
		 * No soname or libnccl.so match was found. Serve a single adopted
		 * custom-named RTLD_LOCAL provider (e.g. dlopen(NULL) lookup) without
		 * caching into real_nccl* or pinning g_plt_provider_map.
		 */
		if (!pick.saw_match && dlsym_cache != NULL &&
		    atomic_load_explicit(&g_plt_provider_map, memory_order_acquire) == NULL &&
		    atomic_load_explicit(&g_dlsym_provider_map, memory_order_acquire) != NULL &&
		    !gate_is_multi_provider()) {
			return atomic_load_explicit(dlsym_cache, memory_order_acquire);
		}
		return NULL;
	}
	if (scoped && mode == PLT_MODE_UNSET) {
		/* First bindings may race a concurrent RTLD_GLOBAL load; everyone follows the winner. */
		int expected = PLT_MODE_UNSET;
		int want = global ? PLT_MODE_GLOBAL : PLT_MODE_SCOPED;
		if (!atomic_compare_exchange_strong_explicit(&g_plt_mode, &expected, want,
							     memory_order_acq_rel, memory_order_acquire) &&
		    expected != want) {
			goto retry;
		}
		mode = want;
	}
	if (global) {
		for (size_t i = 0; i < PLT_SLOTS; i++) {
			if (slots[i].fn != NULL && !slots[i].scoped && caller >= slots[i].lo && caller < slots[i].hi &&
			    slots[i].provider != pick.provider) {
				mark_multi_provider("plt_unscoped_vs_global", name);
				return NULL; /* this caller already used another provider: never guess */
			}
		}
	}
	if (!retained || pick.provider == NULL) {
		/*
		 * Global and caller-scoped calls keep their provider mapped for the full
		 * invocation (including MODE_HOLD), so return uncached while bit 7 blocks
		 * checkpointing. Unscoped fallback pointers may already be stale; fail closed.
		 */
		mark_multi_provider("plt_retain_failed", name);
		return scoped ? pick.sym : NULL;
	}

	struct link_map *pinned = NULL;
	if (atomic_compare_exchange_strong_explicit(&g_plt_provider_map, &pinned, pick.provider,
						    memory_order_seq_cst, memory_order_seq_cst)) {
		pinned = pick.provider;
	}
	struct link_map *dlsym_prov = atomic_load_explicit(&g_dlsym_provider_map, memory_order_seq_cst);
	if (pinned != pick.provider || (dlsym_prov != NULL && dlsym_prov != pick.provider)) {
		const char *reason = !scoped ? "ambiguous_plt_caller"
					     : (pinned != pick.provider ? "plt_mismatch" : "plt_vs_dlsym");
		mark_multi_provider(reason, name);
		if (!scoped) {
			return NULL;
		}
	}
	if (!scoped && gate_is_multi_provider()) {
		return NULL;
	}
	if (global) {
		if (mode == PLT_MODE_GLOBAL && pinned == pick.provider) {
			void *expected_fn = NULL;
			if (!atomic_compare_exchange_strong_explicit(cache, &expected_fn, pick.sym,
								     memory_order_acq_rel, memory_order_acquire) &&
			    expected_fn != pick.sym) {
				mark_multi_provider("plt_symbol_mismatch", name);
			}
		}
		return pick.sym;
	}
	if (who.found && now.valid) {
		struct loader_counts after = {0, 0, false};
		gate_iterate_phdr(loader_counts_cb, &after);
		if (after.valid && after.subs == now.subs &&
		    (scoped || (after.adds == now.adds && !gate_is_multi_provider()))) {
			struct plt_slot entry = {
				.lo = who.lo,
				.hi = who.hi,
				.adds = now.adds,
				.subs = now.subs,
				.provider = pick.provider,
				.fn = pick.sym,
				.scoped = scoped,
			};
			plt_slot_store(slots, caller, &entry);
		}
	}
	return pick.sym;
}

static inline void *resolve_nccl(_Atomic(void *) *cache, _Atomic(void *) *dlsym_cache, struct plt_slot *slots,
				 const char *name, const void *ret_addr) {
	if (g_walk_fork_owner) {
		return NULL;
	}
	if (atomic_load_explicit(&g_plt_mode, memory_order_acquire) == PLT_MODE_GLOBAL) {
		void *fn = atomic_load_explicit(cache, memory_order_acquire);
		if (fn != NULL) {
			return fn;
		}
	}
	struct loader_counts now = {0, 0, false};
	gate_iterate_phdr(loader_counts_cb, &now);
	void *hit = plt_slot_lookup(slots, (uintptr_t)ret_addr, &now);
	if (hit != NULL) {
		return hit;
	}
	return resolve_nccl_slow(cache, dlsym_cache, slots, name, ret_addr, now);
}

static const char *const kCUDADriverSonames[] = {
	"libcuda.so.1",
	"libcuda.so",
	NULL,
};

typedef int (*cudaEventCreateWithFlags_fn)(cudaEvent_t *event, unsigned int flags);
typedef int (*cudaEventRecord_fn)(cudaEvent_t event, cudaStream_t stream);
typedef int (*cudaEventQuery_fn)(cudaEvent_t event);
typedef int (*cudaEventDestroy_fn)(cudaEvent_t event);
typedef int (*cuStreamQuery_fn)(cudaStream_t stream);
typedef int (*cudaStreamSynchronize_fn)(cudaStream_t stream);

static _Atomic(void *) fn_cudaEventCreateWithFlags = NULL;
static _Atomic(void *) fn_cudaEventRecord = NULL;
static _Atomic(void *) fn_cudaEventQuery = NULL;
static _Atomic(void *) fn_cudaEventDestroy = NULL;
static _Atomic(void *) fn_cuStreamQuery = NULL;
static _Atomic(void *) fn_cudaStreamSynchronize = NULL;

static void *resolve_cudart(_Atomic(void *) *cache, const char *name) {
	void *fn = atomic_load_explicit(cache, memory_order_acquire);
	if (fn != NULL) {
		return fn;
	}
	fn = resolve_symbol_lazy(name, kCUDARTSonames, "libcudart");
	if (fn == NULL) {
		fn = resolve_symbol_lazy(name, NULL, "libtorch_cuda");
	}
	if (fn != NULL) {
		atomic_store_explicit(cache, fn, memory_order_release);
	}
	return fn;
}

static void *resolve_cuda_driver(_Atomic(void *) *cache, const char *name) {
	void *fn = atomic_load_explicit(cache, memory_order_acquire);
	if (fn != NULL) {
		return fn;
	}
	fn = resolve_symbol_lazy(name, kCUDADriverSonames, "libcuda.so");
	if (fn != NULL) {
		atomic_store_explicit(cache, fn, memory_order_release);
	}
	return fn;
}

static void set_flag(uint32_t bit) {
	atomic_fetch_or_explicit(&hibernaut_gate_status.flags, bit, memory_order_release);
}

static void clear_flags(uint32_t mask) {
	atomic_fetch_and_explicit(&hibernaut_gate_status.flags, ~mask, memory_order_seq_cst);
}

static void clear_transient_sync_flags(void) {
	uint32_t mask = GATE_FLAG_SYNC_TIMEOUT;
	if (!atomic_load_explicit(&g_stream_overflow, memory_order_acquire)) {
		mask |= GATE_FLAG_SYNC_UNAVAILABLE;
	}
	clear_flags(mask);
	if (atomic_load_explicit(&g_stream_overflow, memory_order_seq_cst)) {
		set_flag(GATE_FLAG_SYNC_UNAVAILABLE);
	}
}

__attribute__((noinline))
static struct hibernaut_gate_cmd *ensure_cmd_mapped_slow(void) {
	pthread_mutex_lock(&g_cmd_mu);
	int state = atomic_load_explicit(&g_cmd_state, memory_order_relaxed);
	if (state != 0) {
		struct hibernaut_gate_cmd *existing = atomic_load_explicit(&g_cmd, memory_order_relaxed);
		pthread_mutex_unlock(&g_cmd_mu);
		return state == 1 ? existing : NULL;
	}
	const char *path = getenv(ENV_CMD_PATH);
	if (path == NULL || path[0] == '\0') {
		path = DEFAULT_CMD_PATH;
	}
	int fd = -1;
	for (int tries = 0; tries < 16; tries++) {
		fd = open(path, O_RDONLY | O_NOFOLLOW | O_CLOEXEC | O_NONBLOCK);
		if (fd >= 0 || errno != EINTR) {
			break;
		}
	}
	if (fd < 0) {
		int err = errno;
		if (err != EINTR && err != EAGAIN) {
			set_flag(GATE_FLAG_CMD_UNMAPPED);
			log_cmd_unmapped_once("open", err);
			atomic_store_explicit(&g_cmd_state, 2, memory_order_release);
		}
		pthread_mutex_unlock(&g_cmd_mu);
		return NULL;
	}
	struct stat st;
	int frc = -1;
	for (int tries = 0; tries < 16; tries++) {
		frc = fstat(fd, &st);
		if (frc == 0 || errno != EINTR) {
			break;
		}
	}
	if (frc != 0 || !S_ISREG(st.st_mode) || st.st_size != (off_t)HIBERNAUT_CMD_PAGE_SIZE) {
		int err = frc != 0 ? errno : 0;
		close(fd);
		if (frc == 0 || (err != EINTR && err != EAGAIN)) {
			set_flag(GATE_FLAG_CMD_UNMAPPED);
			log_cmd_unmapped_once(frc != 0 ? "fstat" : "stat_check", err);
			atomic_store_explicit(&g_cmd_state, 2, memory_order_release);
		}
		pthread_mutex_unlock(&g_cmd_mu);
		return NULL;
	}
	void *mem = mmap(NULL, HIBERNAUT_CMD_PAGE_SIZE, PROT_READ, MAP_SHARED, fd, 0);
	int mmap_err = mem == MAP_FAILED ? errno : 0;
	close(fd);
	if (mem == MAP_FAILED) {
		set_flag(GATE_FLAG_CMD_UNMAPPED);
		log_cmd_unmapped_once("mmap", mmap_err);
		atomic_store_explicit(&g_cmd_state, 2, memory_order_release);
		pthread_mutex_unlock(&g_cmd_mu);
		return NULL;
	}
	struct hibernaut_gate_cmd *cmd = (struct hibernaut_gate_cmd *)mem;
	atomic_store_explicit(&g_cmd, cmd, memory_order_release);
	atomic_store_explicit(&g_cmd_state, 1, memory_order_release);
	pthread_mutex_unlock(&g_cmd_mu);
	return cmd;
}

static struct hibernaut_gate_cmd *ensure_cmd_mapped(void) {
	int state = atomic_load_explicit(&g_cmd_state, memory_order_acquire);
	if (state == 1) {
		return atomic_load_explicit(&g_cmd, memory_order_acquire);
	}
	if (state == 2) {
		return NULL;
	}
	return ensure_cmd_mapped_slow();
}

static bool read_cmd(struct hibernaut_gate_cmd *cmd, struct cmd_snapshot *out) {
	if (cmd == NULL) {
		return false;
	}
	if (cmd->magic != HIBERNAUT_CMD_MAGIC || cmd->version != HIBERNAUT_CMD_VERSION) {
		set_flag(GATE_FLAG_CMD_UNMAPPED);
		log_cmd_unmapped_once("magic", 0);
		return false;
	}
	for (unsigned int spins = 0;; spins++) {
		uint32_t s1 = atomic_load_explicit(&cmd->seq, memory_order_acquire);
		if ((s1 & 1u) != 0u) {
			if (spins >= 1024u) {
				struct timespec ts = {
					.tv_sec = 0,
					.tv_nsec = 50 * 1000 * 1000,
				};
				(void)syscall(SYS_futex, (uint32_t *)&cmd->seq, FUTEX_WAIT, s1, &ts, NULL, 0);
			} else if (spins > 64u) {
				sched_yield();
			}
			continue;
		}
		out->seq = s1;
		out->mode = atomic_load_explicit(&cmd->mode, memory_order_acquire);
		out->gen = atomic_load_explicit(&cmd->gen, memory_order_acquire);
		out->target = atomic_load_explicit(&cmd->target, memory_order_acquire);
		out->flags = atomic_load_explicit(&cmd->flags, memory_order_acquire);
		atomic_thread_fence(memory_order_acquire);
		uint32_t s2 = atomic_load_explicit(&cmd->seq, memory_order_acquire);
		if (s1 == s2) {
			return true;
		}
		if (spins > 64u) {
			sched_yield();
		}
	}
}

static void track_stream(cudaStream_t stream) {
	if (stream == NULL) {
		set_flag(GATE_FLAG_DEFAULT_STREAM_USED);
	}
	pthread_mutex_lock(&g_stream_mu);
	for (uint32_t i = 0; i < g_stream_count; i++) {
		if (g_streams[i] == stream) {
			pthread_mutex_unlock(&g_stream_mu);
			return;
		}
	}
	if (g_stream_count < MAX_TRACKED_STREAMS) {
		g_streams[g_stream_count++] = stream;
		atomic_store_explicit(&hibernaut_gate_status.stream_count, g_stream_count, memory_order_release);
	} else {
		atomic_store_explicit(&g_stream_overflow, true, memory_order_seq_cst);
		set_flag(GATE_FLAG_SYNC_UNAVAILABLE);
	}
	pthread_mutex_unlock(&g_stream_mu);
}

static void untrack_stream(cudaStream_t stream) {
	if (stream == NULL) {
		return;
	}
	pthread_mutex_lock(&g_stream_mu);
	for (uint32_t i = 0; i < g_stream_count; i++) {
		if (g_streams[i] == stream) {
			g_stream_count--;
			for (uint32_t j = i; j < g_stream_count; j++) {
				g_streams[j] = g_streams[j + 1];
			}
			atomic_store_explicit(&hibernaut_gate_status.stream_count, g_stream_count, memory_order_release);
			break;
		}
	}
	pthread_mutex_unlock(&g_stream_mu);
}

static int64_t monotonic_ns(void) {
	struct timespec ts;
	clock_gettime(CLOCK_MONOTONIC, &ts);
	return (int64_t)ts.tv_sec * 1000000000ll + (int64_t)ts.tv_nsec;
}

static int64_t sync_timeout_ns(void) {
	const char *raw = getenv(ENV_SYNC_TIMEOUT_MS);
	if (raw == NULL || raw[0] == '\0') {
		return DEFAULT_SYNC_TIMEOUT_MS * 1000000ll;
	}
	int64_t ms = 0;
	for (const char *p = raw; *p != '\0'; p++) {
		if (*p < '0' || *p > '9') {
			return DEFAULT_SYNC_TIMEOUT_MS * 1000000ll;
		}
		int digit = *p - '0';
		if (ms > (MAX_SYNC_TIMEOUT_MS - digit) / 10) {
			ms = MAX_SYNC_TIMEOUT_MS;
			continue;
		}
		ms = ms * 10 + digit;
	}
	if (ms < MIN_SYNC_TIMEOUT_MS) {
		ms = MIN_SYNC_TIMEOUT_MS;
	} else if (ms > MAX_SYNC_TIMEOUT_MS) {
		ms = MAX_SYNC_TIMEOUT_MS;
	}
	return ms * 1000000ll;
}

static bool sync_tracked_streams(void) {
	cudaStream_t local_streams[MAX_TRACKED_STREAMS];
	uint32_t count = 0;
	pthread_mutex_lock(&g_stream_mu);
	bool overflow = atomic_load_explicit(&g_stream_overflow, memory_order_acquire);
	count = g_stream_count;
	if (!overflow && count > 0) {
		memcpy(local_streams, g_streams, count * sizeof(cudaStream_t));
	}
	pthread_mutex_unlock(&g_stream_mu);

	if (overflow) {
		set_flag(GATE_FLAG_SYNC_UNAVAILABLE);
		return false;
	}
	if (count == 0) {
		return true;
	}

	cudaEventCreateWithFlags_fn ev_create =
		(cudaEventCreateWithFlags_fn)resolve_cudart(&fn_cudaEventCreateWithFlags, "cudaEventCreateWithFlags");
	cudaEventRecord_fn ev_record =
		(cudaEventRecord_fn)resolve_cudart(&fn_cudaEventRecord, "cudaEventRecord");
	cudaEventQuery_fn ev_query =
		(cudaEventQuery_fn)resolve_cudart(&fn_cudaEventQuery, "cudaEventQuery");
	cudaEventDestroy_fn ev_destroy =
		(cudaEventDestroy_fn)resolve_cudart(&fn_cudaEventDestroy, "cudaEventDestroy");

	if (ev_create != NULL && ev_record != NULL && ev_query != NULL && ev_destroy != NULL) {
		cudaEvent_t events[MAX_TRACKED_STREAMS];
		bool done[MAX_TRACKED_STREAMS];
		memset(events, 0, sizeof(events));
		memset(done, 0, sizeof(done));

		bool ok = true;
		for (uint32_t i = 0; i < count; i++) {
			if (ev_create(&events[i], CUDA_EVENT_DISABLE_TIMING) != CUDA_SUCCESS) {
				events[i] = NULL;
				set_flag(GATE_FLAG_SYNC_UNAVAILABLE);
				ok = false;
				break;
			}
			int rec_rc = ev_record(events[i], local_streams[i]);
			if (rec_rc != CUDA_SUCCESS) {
				(void)ev_destroy(events[i]);
				events[i] = NULL;
				if (rec_rc == CUDA_ERROR_INVALID_HANDLE && local_streams[i] != NULL) {
					done[i] = true;
					untrack_stream(local_streams[i]);
					continue;
				}
				set_flag(GATE_FLAG_SYNC_UNAVAILABLE);
				ok = false;
				break;
			}
		}

		if (ok) {
			int64_t deadline = monotonic_ns() + sync_timeout_ns();
			int64_t sleep_ns = 100000ll; /* 100 us initial backoff */
			for (;;) {
				uint32_t remaining = 0;
				for (uint32_t i = 0; i < count; i++) {
					if (done[i]) {
						continue;
					}
					int rc = ev_query(events[i]);
					if (rc == CUDA_SUCCESS) {
						done[i] = true;
					} else if (rc == CUDA_ERROR_NOT_READY) {
						remaining++;
					} else {
						set_flag(GATE_FLAG_SYNC_UNAVAILABLE);
						ok = false;
						break;
					}
				}
				if (!ok || remaining == 0) {
					break;
				}
				int64_t now = monotonic_ns();
				if (now >= deadline) {
					set_flag(GATE_FLAG_SYNC_TIMEOUT);
					ok = false;
					break;
				}
				int64_t wait_ns = sleep_ns;
				if (deadline - now < wait_ns) {
					wait_ns = deadline - now;
				}
				struct timespec ts = {
					.tv_sec = wait_ns / 1000000000ll,
					.tv_nsec = wait_ns % 1000000000ll,
				};
				nanosleep(&ts, NULL);
				if (sleep_ns < 2000000ll) {
					sleep_ns *= 2;
					if (sleep_ns > 2000000ll) {
						sleep_ns = 2000000ll;
					}
				}
			}
		}

		for (uint32_t i = 0; i < count; i++) {
			if (events[i] != NULL) {
				(void)ev_destroy(events[i]);
			}
		}
		return ok;
	}

	/* Bounded CUDA driver API polling when cudart event symbols are unavailable; never call cuCtxSynchronize. */
	cuStreamQuery_fn drv_query =
		(cuStreamQuery_fn)resolve_cuda_driver(&fn_cuStreamQuery, "cuStreamQuery");
	if (drv_query != NULL) {
		bool done[MAX_TRACKED_STREAMS];
		memset(done, 0, sizeof(done));
		int64_t deadline = monotonic_ns() + sync_timeout_ns();
		int64_t sleep_ns = 100000ll;
		for (;;) {
			uint32_t remaining = 0;
			for (uint32_t i = 0; i < count; i++) {
				if (done[i]) {
					continue;
				}
				int rc = drv_query(local_streams[i]);
				if (rc == CUDA_SUCCESS) {
					done[i] = true;
				} else if (rc == CUDA_ERROR_NOT_READY) {
					remaining++;
				} else if (rc == CUDA_ERROR_INVALID_HANDLE && local_streams[i] != NULL) {
					done[i] = true;
					untrack_stream(local_streams[i]);
				} else {
					set_flag(GATE_FLAG_SYNC_UNAVAILABLE);
					return false;
				}
			}
			if (remaining == 0) {
				return true;
			}
			int64_t now = monotonic_ns();
			if (now >= deadline) {
				set_flag(GATE_FLAG_SYNC_TIMEOUT);
				return false;
			}
			int64_t wait_ns = sleep_ns;
			if (deadline - now < wait_ns) {
				wait_ns = deadline - now;
			}
			struct timespec ts = {
				.tv_sec = wait_ns / 1000000000ll,
				.tv_nsec = wait_ns % 1000000000ll,
			};
			nanosleep(&ts, NULL);
			if (sleep_ns < 2000000ll) {
				sleep_ns *= 2;
				if (sleep_ns > 2000000ll) {
					sleep_ns = 2000000ll;
				}
			}
		}
	}

	/* Last-resort fallback when both event and driver query symbols are absent; never call cudaDeviceSynchronize. */
	cudaStreamSynchronize_fn stream_sync =
		(cudaStreamSynchronize_fn)resolve_cudart(&fn_cudaStreamSynchronize, "cudaStreamSynchronize");
	if (stream_sync == NULL) {
		set_flag(GATE_FLAG_SYNC_UNAVAILABLE);
		return false;
	}
	for (uint32_t i = 0; i < count; i++) {
		int rc = stream_sync(local_streams[i]);
		if (rc != CUDA_SUCCESS) {
			if (rc == CUDA_ERROR_INVALID_HANDLE && local_streams[i] != NULL) {
				untrack_stream(local_streams[i]);
				continue;
			}
			set_flag(GATE_FLAG_SYNC_UNAVAILABLE);
			return false;
		}
	}
	return true;
}

static void maybe_sync_at_target(uint64_t gen, uint64_t target) {
	pthread_mutex_lock(&g_sync_mu);
	uint64_t syn = atomic_load_explicit(&hibernaut_gate_status.synced_at, memory_order_acquire);
	if (syn == target || (g_has_sync_attempt && g_last_sync_gen == gen && g_last_sync_target == target)) {
		pthread_mutex_unlock(&g_sync_mu);
		return;
	}
	g_has_sync_attempt = true;
	g_last_sync_gen = gen;
	g_last_sync_target = target;
	clear_transient_sync_flags();
	pthread_mutex_unlock(&g_sync_mu);

	if (sync_tracked_streams()) {
		atomic_store_explicit(&hibernaut_gate_status.synced_at, target, memory_order_release);
	}
}

static void gate_mark_seen(void) {
	atomic_store_explicit(&hibernaut_gate_status.pid, (uint32_t)getpid(), memory_order_relaxed);
	set_flag(GATE_FLAG_NCCL_SEEN);
}

static _Atomic uint64_t g_seen_cmd_gen = 0;

static bool gate_enter(void) {
	struct hibernaut_gate_cmd *cmd = ensure_cmd_mapped();
	if (cmd == NULL) {
		return false;
	}
	for (;;) {
		struct cmd_snapshot c;
		if (!read_cmd(cmd, &c)) {
			return false;
		}
		if (c.mode == GATE_MODE_OPEN) {
			uint32_t f = atomic_load_explicit(&hibernaut_gate_status.flags, memory_order_acquire);
			uint32_t clearable = GATE_FLAG_SYNC_TIMEOUT |
				(atomic_load_explicit(&g_stream_overflow, memory_order_acquire) ? 0u : GATE_FLAG_SYNC_UNAVAILABLE);
			if ((f & clearable) != 0u) {
				clear_transient_sync_flags();
			}
			if (atomic_load_explicit(&g_seen_cmd_gen, memory_order_relaxed) != c.gen) {
				atomic_store_explicit(&g_seen_cmd_gen, c.gen, memory_order_release);
			}
		} else if (c.gen != 0 && atomic_load_explicit(&g_seen_cmd_gen, memory_order_acquire) != c.gen) {
			uint64_t prev_gen = atomic_exchange_explicit(&g_seen_cmd_gen, c.gen, memory_order_acq_rel);
			if (prev_gen != c.gen) {
				clear_transient_sync_flags();
			}
		}
		uint64_t cur = atomic_load_explicit(&hibernaut_gate_status.entered, memory_order_acquire);
		if (c.mode == GATE_MODE_OPEN || (c.mode == GATE_MODE_TARGET && cur < c.target)) {
			uint64_t ticket = atomic_fetch_add_explicit(&hibernaut_gate_status.entered, 1, memory_order_acq_rel) + 1;
			struct cmd_snapshot c2;
			if (!read_cmd(cmd, &c2)) {
				return true;
			}
			if (c2.mode == GATE_MODE_OPEN || (c2.mode == GATE_MODE_TARGET && ticket <= c2.target)) {
				uint64_t iss = atomic_load_explicit(&hibernaut_gate_status.issued, memory_order_acquire);
				if (ticket >= iss + 2) {
					set_flag(GATE_FLAG_CONCURRENT_LAUNCH);
					log_concurrent_once(ticket, iss);
				}
				return true;
			}
			atomic_fetch_sub_explicit(&hibernaut_gate_status.entered, 1, memory_order_acq_rel);
			continue;
		}

		atomic_fetch_add_explicit(&hibernaut_gate_status.waiting, 1, memory_order_acq_rel);
		atomic_fetch_add_explicit(&hibernaut_gate_status.parks, 1, memory_order_relaxed);
		uint64_t ent = atomic_load_explicit(&hibernaut_gate_status.entered, memory_order_acquire);
		uint64_t iss = atomic_load_explicit(&hibernaut_gate_status.issued, memory_order_acquire);
		uint64_t syn = atomic_load_explicit(&hibernaut_gate_status.synced_at, memory_order_acquire);
		if (c.mode == GATE_MODE_TARGET && ent == c.target && iss == c.target && syn != c.target) {
			maybe_sync_at_target(c.gen, c.target);
		}
		struct timespec ts = {
			.tv_sec = 0,
			.tv_nsec = 250 * 1000 * 1000,
		};
		/* Shared (non-PRIVATE) futex wait so host-pidns wakes reach container waiters. */
		(void)syscall(SYS_futex, (uint32_t *)&cmd->seq, FUTEX_WAIT, c.seq, &ts, NULL, 0);
		atomic_fetch_sub_explicit(&hibernaut_gate_status.waiting, 1, memory_order_acq_rel);
	}
}

static void gate_exit(void) {
	if (atomic_load_explicit(&g_cmd_state, memory_order_acquire) != 1) {
		return;
	}
	uint32_t f = atomic_load_explicit(&hibernaut_gate_status.flags, memory_order_acquire);
	if ((f & GATE_FLAG_CMD_UNMAPPED) != 0u) {
		return;
	}
	atomic_fetch_add_explicit(&hibernaut_gate_status.issued, 1, memory_order_acq_rel);
}

static void fork_prepare(void) {
	const struct timespec poll = {.tv_sec = 0, .tv_nsec = FORK_POLL_NS};
	const struct timespec open_for = {.tv_sec = 0, .tv_nsec = FORK_OPEN_NS};
	for (int round = 1;; round++) {
		pthread_mutex_lock(&g_walk_mu);
		for (int i = 0; i < FORK_CLOSED_POLLS && atomic_load(&g_walk_active) != 0; i++) {
			(void)syscall(SYS_nanosleep, &poll, NULL); /* not a cancellation point */
		}
		if (atomic_load(&g_walk_active) == 0 || round >= FORK_MAX_ROUNDS) {
			break; /* keep g_walk_mu until the fork is done */
		}
		pthread_mutex_unlock(&g_walk_mu);
		(void)syscall(SYS_nanosleep, &open_for, NULL); /* not a cancellation point */
	}
	g_walk_fork_owner = true;
	/* Last: a gated call inside a foreign callback may hold these. */
	pthread_mutex_lock(&g_cmd_mu);
	pthread_mutex_lock(&g_stream_mu);
	pthread_mutex_lock(&g_sync_mu);
}

static void fork_release(void) {
	pthread_mutex_unlock(&g_sync_mu);
	pthread_mutex_unlock(&g_stream_mu);
	pthread_mutex_unlock(&g_cmd_mu);
	g_walk_fork_owner = false;
	pthread_mutex_unlock(&g_walk_mu);
}

static void fork_parent(void) {
	fork_release();
}

static void fork_child(void) {
	atomic_store(&g_walk_active, 0); /* the walkers do not exist in the child */
	fork_release();
	uint32_t preserved = atomic_load_explicit(&hibernaut_gate_status.flags, memory_order_relaxed) &
		(GATE_FLAG_CMD_UNMAPPED | GATE_FLAG_MULTI_PROVIDER);
	atomic_store_explicit(&hibernaut_gate_status.flags, preserved, memory_order_relaxed);
	atomic_store_explicit(&hibernaut_gate_status.waiting, 0, memory_order_relaxed);
	atomic_store_explicit(&hibernaut_gate_status.entered, 0, memory_order_relaxed);
	atomic_store_explicit(&hibernaut_gate_status.issued, 0, memory_order_relaxed);
	atomic_store_explicit(&hibernaut_gate_status.synced_at, 0, memory_order_relaxed);
	atomic_store_explicit(&hibernaut_gate_status.parks, 0, memory_order_relaxed);
	atomic_store_explicit(&hibernaut_gate_status.pid, (uint32_t)getpid(), memory_order_relaxed);
	atomic_store_explicit(&hibernaut_gate_status.stream_count, 0, memory_order_relaxed);
	atomic_store_explicit(&g_seen_cmd_gen, 0, memory_order_relaxed);
	g_stream_count = 0;
	atomic_store_explicit(&g_stream_overflow, false, memory_order_relaxed);
	g_has_sync_attempt = false;
	g_last_sync_gen = 0;
	g_last_sync_target = 0;
	tls_group_depth = 0;
	tls_enter_depth = 0;
	tls_group_owns_gate = false;
	atomic_store_explicit(&g_diag_concurrent_logged, 0, memory_order_relaxed);
	if ((preserved & GATE_FLAG_CMD_UNMAPPED) == 0u) {
		atomic_store_explicit(&g_diag_unmapped_logged, 0, memory_order_relaxed);
	}
	if ((preserved & GATE_FLAG_MULTI_PROVIDER) == 0u) {
		atomic_store_explicit(&g_diag_multi_provider_logged, 0, memory_order_relaxed);
	}
}

__attribute__((constructor))
static void hibernaut_gate_ctor(void) {
	atomic_store_explicit(&hibernaut_gate_status.pid, (uint32_t)getpid(), memory_order_relaxed);
	(void)pthread_atfork(fork_prepare, fork_parent, fork_child);
}

#define GATE_ENTER_OUTER(entered_var)                       \
	bool entered_var = false;                           \
	gate_mark_seen();                                   \
	if (tls_enter_depth == 0 && tls_group_depth == 0) { \
		entered_var = gate_enter();                 \
	}                                                   \
	tls_enter_depth++;

#define GATE_EXIT_OUTER(entered_var) \
	if (tls_enter_depth > 0) {   \
		tls_enter_depth--;   \
	}                            \
	if (entered_var) {           \
		gate_exit();         \
	}

#define GATE_UNPAREN(...) __VA_ARGS__

#define GATE_CALLER_ADDR() __builtin_extract_return_addr(__builtin_return_address(0))

#define DEFINE_NCCL_STREAM_WRAPPER(name, params, args)                                         \
	static _Atomic(void *) real_##name = NULL;                                             \
	static _Atomic(void *) dlsym_real_##name = NULL;                                       \
	static __thread struct plt_slot tls_plt_##name[PLT_SLOTS];                             \
	static inline ncclResult_t gate_call_##name(void *raw_fn, GATE_UNPAREN params) {       \
		if (raw_fn == NULL || g_walk_fork_owner) {                                     \
			return NCCL_SYSTEM_ERROR;                                              \
		}                                                                              \
		typedef ncclResult_t (*fn_t) params;                                           \
		fn_t real_fn = (fn_t)raw_fn;                                                   \
		GATE_ENTER_OUTER(entered);                                                     \
		track_stream(stream);                                                          \
		ncclResult_t rc = real_fn args;                                                \
		GATE_EXIT_OUTER(entered);                                                      \
		return rc;                                                                     \
	}                                                                                      \
	__attribute__((visibility("default"), noinline))                                       \
	ncclResult_t name params {                                                             \
		void *raw_fn = resolve_nccl(&real_##name, &dlsym_real_##name,                  \
					    tls_plt_##name, #name, GATE_CALLER_ADDR());        \
		return gate_call_##name(raw_fn, GATE_UNPAREN args);                            \
	}                                                                                      \
	static ncclResult_t dlsym_##name params {                                              \
		void *raw_fn = atomic_load_explicit(&dlsym_real_##name, memory_order_acquire); \
		return gate_call_##name(raw_fn, GATE_UNPAREN args);                            \
	}

#define DEFINE_NCCL_PLAIN_WRAPPER(name, params, args)                                          \
	static _Atomic(void *) real_##name = NULL;                                             \
	static _Atomic(void *) dlsym_real_##name = NULL;                                       \
	static __thread struct plt_slot tls_plt_##name[PLT_SLOTS];                             \
	static inline ncclResult_t gate_call_##name(void *raw_fn, GATE_UNPAREN params) {       \
		if (raw_fn == NULL || g_walk_fork_owner) {                                     \
			return NCCL_SYSTEM_ERROR;                                              \
		}                                                                              \
		typedef ncclResult_t (*fn_t) params;                                           \
		fn_t real_fn = (fn_t)raw_fn;                                                   \
		GATE_ENTER_OUTER(entered);                                                     \
		ncclResult_t rc = real_fn args;                                                \
		GATE_EXIT_OUTER(entered);                                                      \
		return rc;                                                                     \
	}                                                                                      \
	__attribute__((visibility("default"), noinline))                                       \
	ncclResult_t name params {                                                             \
		void *raw_fn = resolve_nccl(&real_##name, &dlsym_real_##name,                  \
					    tls_plt_##name, #name, GATE_CALLER_ADDR());        \
		return gate_call_##name(raw_fn, GATE_UNPAREN args);                            \
	}                                                                                      \
	static ncclResult_t dlsym_##name params {                                              \
		void *raw_fn = atomic_load_explicit(&dlsym_real_##name, memory_order_acquire); \
		return gate_call_##name(raw_fn, GATE_UNPAREN args);                            \
	}

DEFINE_NCCL_STREAM_WRAPPER(ncclAllReduce,
	(const void *sendbuff, void *recvbuff, size_t count,
	 ncclDataType_t datatype, ncclRedOp_t op, ncclComm_t comm, cudaStream_t stream),
	(sendbuff, recvbuff, count, datatype, op, comm, stream))

DEFINE_NCCL_STREAM_WRAPPER(ncclBroadcast,
	(const void *sendbuff, void *recvbuff, size_t count,
	 ncclDataType_t datatype, int root, ncclComm_t comm, cudaStream_t stream),
	(sendbuff, recvbuff, count, datatype, root, comm, stream))

DEFINE_NCCL_STREAM_WRAPPER(ncclBcast,
	(void *buff, size_t count, ncclDataType_t datatype,
	 int root, ncclComm_t comm, cudaStream_t stream),
	(buff, count, datatype, root, comm, stream))

DEFINE_NCCL_STREAM_WRAPPER(ncclReduce,
	(const void *sendbuff, void *recvbuff, size_t count,
	 ncclDataType_t datatype, ncclRedOp_t op, int root, ncclComm_t comm, cudaStream_t stream),
	(sendbuff, recvbuff, count, datatype, op, root, comm, stream))

DEFINE_NCCL_STREAM_WRAPPER(ncclAllGather,
	(const void *sendbuff, void *recvbuff, size_t sendcount,
	 ncclDataType_t datatype, ncclComm_t comm, cudaStream_t stream),
	(sendbuff, recvbuff, sendcount, datatype, comm, stream))

DEFINE_NCCL_STREAM_WRAPPER(ncclReduceScatter,
	(const void *sendbuff, void *recvbuff, size_t recvcount,
	 ncclDataType_t datatype, ncclRedOp_t op, ncclComm_t comm, cudaStream_t stream),
	(sendbuff, recvbuff, recvcount, datatype, op, comm, stream))

DEFINE_NCCL_STREAM_WRAPPER(ncclSend,
	(const void *sendbuff, size_t count, ncclDataType_t datatype,
	 int peer, ncclComm_t comm, cudaStream_t stream),
	(sendbuff, count, datatype, peer, comm, stream))

DEFINE_NCCL_STREAM_WRAPPER(ncclRecv,
	(void *recvbuff, size_t count, ncclDataType_t datatype,
	 int peer, ncclComm_t comm, cudaStream_t stream),
	(recvbuff, count, datatype, peer, comm, stream))

static _Atomic(void *) real_ncclGroupStart = NULL;
static _Atomic(void *) dlsym_real_ncclGroupStart = NULL;
static __thread struct plt_slot tls_plt_ncclGroupStart[PLT_SLOTS];
static _Atomic(void *) real_ncclGroupEnd = NULL;
static _Atomic(void *) dlsym_real_ncclGroupEnd = NULL;
static __thread struct plt_slot tls_plt_ncclGroupEnd[PLT_SLOTS];

static inline ncclResult_t gate_call_ncclGroupStart(void *raw_fn) {
	if (raw_fn == NULL || g_walk_fork_owner) {
		return NCCL_SYSTEM_ERROR;
	}
	typedef ncclResult_t (*fn_t)(void);
	fn_t real_fn = (fn_t)raw_fn;
	GATE_ENTER_OUTER(entered);
	ncclResult_t rc = real_fn();
	if (tls_enter_depth > 0) {
		tls_enter_depth--;
	}
	if (tls_enter_depth == 0) {
		if (rc == NCCL_SUCCESS || rc == NCCL_IN_PROGRESS) {
			tls_group_depth++;
			if (entered) {
				tls_group_owns_gate = true;
			}
		} else if (entered) {
			tls_group_owns_gate = false;
			gate_exit();
		}
	}
	return rc;
}

__attribute__((visibility("default"), noinline))
ncclResult_t ncclGroupStart(void) {
	return gate_call_ncclGroupStart(resolve_nccl(&real_ncclGroupStart, &dlsym_real_ncclGroupStart,
						     tls_plt_ncclGroupStart, "ncclGroupStart", GATE_CALLER_ADDR()));
}

static ncclResult_t dlsym_ncclGroupStart(void) {
	return gate_call_ncclGroupStart(atomic_load_explicit(&dlsym_real_ncclGroupStart, memory_order_acquire));
}

static inline ncclResult_t gate_call_ncclGroupEnd(void *raw_fn) {
	if (raw_fn == NULL || g_walk_fork_owner) {
		return NCCL_SYSTEM_ERROR;
	}
	typedef ncclResult_t (*fn_t)(void);
	fn_t real_fn = (fn_t)raw_fn;
	gate_mark_seen();
	tls_enter_depth++;
	ncclResult_t rc = real_fn();
	if (tls_enter_depth > 0) {
		tls_enter_depth--;
	}
	if (tls_enter_depth == 0 && tls_group_depth > 0) {
		tls_group_depth--;
		if (tls_group_depth == 0 && tls_group_owns_gate) {
			tls_group_owns_gate = false;
			gate_exit();
		}
	}
	return rc;
}

__attribute__((visibility("default"), noinline))
ncclResult_t ncclGroupEnd(void) {
	return gate_call_ncclGroupEnd(resolve_nccl(&real_ncclGroupEnd, &dlsym_real_ncclGroupEnd,
						   tls_plt_ncclGroupEnd, "ncclGroupEnd", GATE_CALLER_ADDR()));
}

static ncclResult_t dlsym_ncclGroupEnd(void) {
	return gate_call_ncclGroupEnd(atomic_load_explicit(&dlsym_real_ncclGroupEnd, memory_order_acquire));
}

DEFINE_NCCL_PLAIN_WRAPPER(ncclCommInitRank,
	(ncclComm_t *comm, int nranks, ncclUniqueId commId, int myrank),
	(comm, nranks, commId, myrank))

DEFINE_NCCL_PLAIN_WRAPPER(ncclCommInitRankConfig,
	(ncclComm_t *comm, int nranks, ncclUniqueId commId, int myrank, void *config),
	(comm, nranks, commId, myrank, config))

DEFINE_NCCL_PLAIN_WRAPPER(ncclCommInitRankScalable,
	(ncclComm_t *newcomm, int nranks, int myrank,
	 int nId, ncclUniqueId *commIds, void *config),
	(newcomm, nranks, myrank, nId, commIds, config))

DEFINE_NCCL_PLAIN_WRAPPER(ncclCommInitAll,
	(ncclComm_t *comm, int ndev, const int *devlist),
	(comm, ndev, devlist))

DEFINE_NCCL_PLAIN_WRAPPER(ncclCommSplit,
	(ncclComm_t comm, int color, int key, ncclComm_t *newcomm, void *config),
	(comm, color, key, newcomm, config))

DEFINE_NCCL_PLAIN_WRAPPER(ncclCommDestroy,
	(ncclComm_t comm),
	(comm))

struct gated_nccl_symbol {
	const char *name;
	void *dlsym_wrapper;
	_Atomic(void *) *dlsym_cache;
};

#define GATED_NCCL_ENTRY(name) { #name, (void *)dlsym_##name, &dlsym_real_##name }

static const struct gated_nccl_symbol kGatedNCCLSymbols[] = {
	GATED_NCCL_ENTRY(ncclAllReduce),
	GATED_NCCL_ENTRY(ncclBroadcast),
	GATED_NCCL_ENTRY(ncclBcast),
	GATED_NCCL_ENTRY(ncclReduce),
	GATED_NCCL_ENTRY(ncclAllGather),
	GATED_NCCL_ENTRY(ncclReduceScatter),
	GATED_NCCL_ENTRY(ncclSend),
	GATED_NCCL_ENTRY(ncclRecv),
	GATED_NCCL_ENTRY(ncclGroupStart),
	GATED_NCCL_ENTRY(ncclGroupEnd),
	GATED_NCCL_ENTRY(ncclCommInitRank),
	GATED_NCCL_ENTRY(ncclCommInitRankConfig),
	GATED_NCCL_ENTRY(ncclCommInitRankScalable),
	GATED_NCCL_ENTRY(ncclCommInitAll),
	GATED_NCCL_ENTRY(ncclCommSplit),
	GATED_NCCL_ENTRY(ncclCommDestroy),
};

#undef GATED_NCCL_ENTRY

static const struct gated_nccl_symbol *find_gated_nccl_symbol(const char *name) {
	if (name == NULL || name[0] != 'n' || strncmp(name, "nccl", 4) != 0) {
		return NULL;
	}
	for (size_t i = 0; i < sizeof(kGatedNCCLSymbols) / sizeof(kGatedNCCLSymbols[0]); i++) {
		if (strcmp(name, kGatedNCCLSymbols[i].name) == 0) {
			return &kGatedNCCLSymbols[i];
		}
	}
	return NULL;
}

/*
 * Explicit-handle lookups do not depend on the caller's return address. Chain
 * through the next dlsym interposer (guarded against re-entrancy), validate and
 * retain the single base-namespace NCCL provider (supporting RTLD_LOCAL loaders
 * such as JAX/XLA), and return the corresponding private static gate wrapper.
 */
__attribute__((noinline))
static void *gate_dlsym_handle(void *handle, const char *name) {
	gate_dlsym_fn raw = gate_glibc_dlsym();
	if (raw == NULL) {
		return NULL;
	}
	if (tls_in_dlsym) {
		return raw(handle, name);
	}
	gate_dlsym_fn next = gate_next_dlsym();
	if (next == NULL) {
		next = raw;
	}
	bool saved_next_in_dlsym = tls_in_dlsym;
	tls_in_dlsym = true;
	void *real = next(handle, name);
	tls_in_dlsym = saved_next_in_dlsym;
	if (real == NULL) {
		return NULL;
	}
	const struct gated_nccl_symbol *entry = find_gated_nccl_symbol(name);
	if (entry == NULL) {
		return real;
	}
	Lmid_t lmid = LM_ID_BASE;
	if (dlinfo(handle, RTLD_DI_LMID, &lmid) != 0) {
		(void)dlerror();
		return real;
	}
	if (lmid != LM_ID_BASE) {
		return real;
	}
	struct link_map *hmap = NULL;
	if (dlinfo(handle, RTLD_DI_LINKMAP, &hmap) != 0) {
		(void)dlerror();
		return real;
	}
	if (hmap == NULL || hmap->l_name == NULL || hmap->l_name[0] == '\0') {
		(void)dlerror();
		return real;
	}
	if (real == entry->dlsym_wrapper || is_self_symbol(real)) {
		return real;
	}
	if (atomic_load_explicit(entry->dlsym_cache, memory_order_acquire) == real) {
		struct link_map *dprov = atomic_load_explicit(&g_dlsym_provider_map, memory_order_acquire);
		struct link_map *pprov = atomic_load_explicit(&g_plt_provider_map, memory_order_acquire);
		if (dprov != NULL && (pprov == NULL || pprov == dprov)) {
			return entry->dlsym_wrapper;
		}
		if (dprov != NULL && pprov != NULL && pprov != dprov) {
			mark_multi_provider("dlsym_vs_plt", name);
			return real;
		}
	}
	struct link_map *provider = NULL;
	if (!inspect_nccl_candidate(real, &provider)) {
		(void)dlerror();
		if (g_walk_fork_owner) {
			mark_multi_provider("atfork_unverified_provider", name);
		}
		return real;
	}
	struct link_map *dlsym_prov = atomic_load_explicit(&g_dlsym_provider_map, memory_order_acquire);
	if (dlsym_prov != NULL && dlsym_prov != provider) {
		(void)dlerror();
		mark_multi_provider("dlsym_mismatch", name);
		return real;
	}
	struct link_map *plt_prov = atomic_load_explicit(&g_plt_provider_map, memory_order_seq_cst);
	if (plt_prov != NULL && plt_prov != provider) {
		(void)dlerror();
		mark_multi_provider("dlsym_vs_plt", name);
		return real;
	}
	bool saved_in_dlsym = tls_in_dlsym;
	tls_in_dlsym = true;
	bool retained = retain_nccl_provider(real, provider);
	tls_in_dlsym = saved_in_dlsym;
	if (!retained) {
		(void)dlerror();
		mark_multi_provider("retain_failed", name);
		return real;
	}
	(void)dlerror();
	struct link_map *expected_dlsym = NULL;
	if (!atomic_compare_exchange_strong_explicit(&g_dlsym_provider_map, &expected_dlsym, provider,
						     memory_order_seq_cst, memory_order_seq_cst) &&
	    expected_dlsym != provider) {
		mark_multi_provider("dlsym_mismatch", name);
		return real;
	}
	/* Re-check PLT provider after publishing g_dlsym_provider_map under seq_cst. */
	plt_prov = atomic_load_explicit(&g_plt_provider_map, memory_order_seq_cst);
	if (plt_prov != NULL && plt_prov != provider) {
		mark_multi_provider("dlsym_vs_plt", name);
		return real;
	}
	void *expected_fn = NULL;
	if (!atomic_compare_exchange_strong_explicit(entry->dlsym_cache, &expected_fn, real,
						     memory_order_acq_rel, memory_order_acquire) &&
	    expected_fn != real) {
		mark_multi_provider("dlsym_symbol_mismatch", name);
		return real;
	}
	return entry->dlsym_wrapper;
}

/*
 * glibc selects the RTLD_DEFAULT and RTLD_NEXT search scope from the caller's
 * return address. Keep both helpers noinline and tail-call glibc's dlsym so
 * that return address is preserved; RTLD_DEFAULT already finds our preloaded
 * wrappers.
 */
__attribute__((visibility("default")))
void *dlsym(void *handle, const char *name) {
	if (handle != RTLD_DEFAULT && handle != RTLD_NEXT) {
		return gate_dlsym_handle(handle, name);
	}
	gate_dlsym_fn fn = gate_glibc_dlsym();
	if (fn == NULL) {
		return NULL;
	}
#if GATE_HAS_MUSTTAIL
	__attribute__((musttail)) return fn(handle, name);
#else
	return fn(handle, name);
#endif
}
