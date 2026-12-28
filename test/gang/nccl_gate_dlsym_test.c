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

#define _GNU_SOURCE

#include <assert.h>
#include <dlfcn.h>
#include <fcntl.h>
#include <limits.h>
#include <link.h>
#include <linux/futex.h>
#include <pthread.h>
#include <sched.h>
#include <signal.h>
#include <stdatomic.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/syscall.h>
#include <sys/wait.h>
#include <unistd.h>

#define CMD_MAGIC 0x474e4748u
#define CMD_VER 1u
#define STATUS_MAGIC 0x53474e48u
#define STATUS_VER 1u
#define MODE_OPEN 0u
#define MODE_HOLD 1u
#define MODE_TARGET 2u
#define FLAG_NCCL_SEEN (1u << 0)
#define FLAG_CONCURRENT_LAUNCH (1u << 1)
#define FLAG_MULTI_PROVIDER (1u << 7)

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

typedef struct {
	char internal[128];
} ncclUniqueId;

typedef int (*ar_fn)(const void *, void *, size_t, int, int, void *, void *);
typedef int (*bcast_new_fn)(const void *, void *, size_t, int, int, void *, void *);
typedef int (*bcast_old_fn)(void *, size_t, int, int, void *, void *);
typedef int (*reduce_fn)(const void *, void *, size_t, int, int, int, void *, void *);
typedef int (*ag_fn)(const void *, void *, size_t, int, void *, void *);
typedef int (*rs_fn)(const void *, void *, size_t, int, int, void *, void *);
typedef int (*send_fn)(const void *, size_t, int, int, void *, void *);
typedef int (*recv_fn)(void *, size_t, int, int, void *, void *);
typedef int (*group_fn)(void);
typedef int (*init_rank_fn)(void **, int, ncclUniqueId, int);
typedef int (*init_rank_cfg_fn)(void **, int, ncclUniqueId, int, void *);
typedef int (*init_rank_scal_fn)(void **, int, int, int, ncclUniqueId *, void *);
typedef int (*init_all_fn)(void **, int, const int *);
typedef int (*split_fn)(void *, int, int, void **, void *);
typedef int (*destroy_fn)(void *);
typedef int (*get_ver_fn)(int *);

static const char *const kGatedNames[16] = {
	"ncclAllReduce",
	"ncclBroadcast",
	"ncclBcast",
	"ncclReduce",
	"ncclAllGather",
	"ncclReduceScatter",
	"ncclSend",
	"ncclRecv",
	"ncclGroupStart",
	"ncclGroupEnd",
	"ncclCommInitRank",
	"ncclCommInitRankConfig",
	"ncclCommInitRankScalable",
	"ncclCommInitAll",
	"ncclCommSplit",
	"ncclCommDestroy",
};

static int g_cmd_fd = -1;
static void *g_wake_map = NULL;
static uint32_t g_seq = 2;

static void init_cmd_page(void) {
	const char *cmd_path = getenv("HIBERNAUT_GANG_CMD_PATH");
	assert(cmd_path != NULL);
	g_cmd_fd = open(cmd_path, O_RDWR | O_CREAT | O_TRUNC, 0444);
	assert(g_cmd_fd >= 0);
	uint8_t page[4096];
	memset(page, 0, sizeof(page));
	uint32_t magic = CMD_MAGIC, ver = CMD_VER, seq = 2;
	memcpy(page + 0, &magic, 4);
	memcpy(page + 4, &ver, 4);
	memcpy(page + 8, &seq, 4);
	assert(pwrite(g_cmd_fd, page, sizeof(page), 0) == (ssize_t)sizeof(page));
	g_wake_map = mmap(NULL, 4096, PROT_READ, MAP_SHARED, g_cmd_fd, 0);
	assert(g_wake_map != MAP_FAILED);
}

static void write_cmd(uint32_t mode, uint64_t gen, uint64_t target) {
	uint32_t odd = g_seq + 1;
	uint32_t even = g_seq + 2;
	uint64_t flags = 0;
	assert(pwrite(g_cmd_fd, &odd, sizeof(odd), 8) == (ssize_t)sizeof(odd));
	assert(pwrite(g_cmd_fd, &mode, sizeof(mode), 12) == (ssize_t)sizeof(mode));
	assert(pwrite(g_cmd_fd, &gen, sizeof(gen), 16) == (ssize_t)sizeof(gen));
	assert(pwrite(g_cmd_fd, &target, sizeof(target), 24) == (ssize_t)sizeof(target));
	assert(pwrite(g_cmd_fd, &flags, sizeof(flags), 32) == (ssize_t)sizeof(flags));
	assert(pwrite(g_cmd_fd, &even, sizeof(even), 8) == (ssize_t)sizeof(even));
	g_seq = even;
	syscall(SYS_futex, (uint32_t *)((char *)g_wake_map + 8), FUTEX_WAKE, INT_MAX, NULL, NULL, 0);
}

static void wait_until_u64(_Atomic uint64_t *p, uint64_t want) {
	for (int i = 0; i < 600; i++) {
		if (atomic_load(p) == want) return;
		usleep(5000);
	}
	fprintf(stderr, "timeout waiting for u64=%llu (got %llu)\n",
		(unsigned long long)want, (unsigned long long)atomic_load(p));
	abort();
}

static void wait_until_u32(_Atomic uint32_t *p, uint32_t want) {
	for (int i = 0; i < 600; i++) {
		if (atomic_load(p) == want) return;
		usleep(5000);
	}
	fprintf(stderr, "timeout waiting for u32=%u (got %u)\n", want, atomic_load(p));
	abort();
}

static void *sym_base(void *addr) {
	Dl_info info;
	assert(addr != NULL);
	assert(dladdr(addr, &info) != 0);
	return info.dli_fbase;
}

static struct gate_status *get_status(void **out_gate_base) {
	struct gate_status *st = (struct gate_status *)dlsym(RTLD_DEFAULT, "hibernaut_gate_status");
	assert(st != NULL);
	assert(st->magic == STATUS_MAGIC);
	assert(st->version == STATUS_VER);
	if (out_gate_base != NULL) {
		*out_gate_base = sym_base(st);
	}
	return st;
}

struct freeze_worker_args {
	ar_fn ar;
	group_fn gs;
	group_fn ge;
};

static void *freeze_worker(void *arg) {
	const struct freeze_worker_args *a = (const struct freeze_worker_args *)arg;
	void *stream = (void *)0x1000;
	assert(a->ar(NULL, NULL, 8, 0, 0, NULL, stream) == 0);
	assert(a->gs() == 0);
	assert(a->ar(NULL, NULL, 16, 0, 0, NULL, stream) == 0);
	assert(a->ge() == 0);
	assert(a->ar(NULL, NULL, 32, 0, 0, NULL, stream) == 0);
	return NULL;
}

static void run_local_gate(const char *nccl_path, const char *cudart_path) {
	init_cmd_page();
	void *gate_base = NULL;
	struct gate_status *st = get_status(&gate_base);

	void *nccl_h = dlopen(nccl_path, RTLD_LOCAL | RTLD_NOW);
	assert(nccl_h != NULL);
	void *cudart_h = dlopen(cudart_path, RTLD_LOCAL | RTLD_NOW);
	assert(cudart_h != NULL);

	/* Missing symbol and wrong-handle lookups must return NULL and set dlerror(). */
	(void)dlerror();
	assert(dlsym(cudart_h, "ncclAllReduce") == NULL);
	assert(dlerror() != NULL);

	(void)dlerror();
	assert(dlsym(nccl_h, "ncclNoSuchSymbol") == NULL);
	assert(dlerror() != NULL);

	/* Ungated symbols must pass straight through to the RTLD_LOCAL provider. */
	(void)dlerror();
	get_ver_fn get_ver = (get_ver_fn)dlsym(nccl_h, "ncclGetVersion");
	assert(get_ver != NULL);
	assert(dlerror() == NULL);
	void *nccl_base = sym_base((void *)get_ver);
	assert(nccl_base != gate_base);
	int ver = 0;
	assert(get_ver(&ver) == 0 && ver == 22105);

	_Atomic uint32_t *call_mask = (_Atomic uint32_t *)dlsym(nccl_h, "fake_dlsym_call_mask");
	_Atomic int *ar_calls = (_Atomic int *)dlsym(nccl_h, "fake_dlsym_ar_calls");
	_Atomic int *gs_calls = (_Atomic int *)dlsym(nccl_h, "fake_dlsym_gs_calls");
	_Atomic int *ge_calls = (_Atomic int *)dlsym(nccl_h, "fake_dlsym_ge_calls");
	assert(call_mask != NULL && ar_calls != NULL && gs_calls != NULL && ge_calls != NULL);

	/* Resolve all 16 gated symbols from the RTLD_LOCAL handle; all must return gate wrappers. */
	void *ptrs[16];
	for (size_t i = 0; i < 16; i++) {
		(void)dlerror();
		ptrs[i] = dlsym(nccl_h, kGatedNames[i]);
		const char *err = dlerror();
		assert(ptrs[i] != NULL);
		assert(err == NULL);
		assert(sym_base(ptrs[i]) == gate_base);
	}
	assert((atomic_load(&st->flags) & FLAG_NCCL_SEEN) == 0);

	ar_fn fn_ar = (ar_fn)ptrs[0];
	bcast_new_fn fn_broadcast = (bcast_new_fn)ptrs[1];
	bcast_old_fn fn_bcast = (bcast_old_fn)ptrs[2];
	reduce_fn fn_reduce = (reduce_fn)ptrs[3];
	ag_fn fn_ag = (ag_fn)ptrs[4];
	rs_fn fn_rs = (rs_fn)ptrs[5];
	send_fn fn_send = (send_fn)ptrs[6];
	recv_fn fn_recv = (recv_fn)ptrs[7];
	group_fn fn_gs = (group_fn)ptrs[8];
	group_fn fn_ge = (group_fn)ptrs[9];
	init_rank_fn fn_ir = (init_rank_fn)ptrs[10];
	init_rank_cfg_fn fn_irc = (init_rank_cfg_fn)ptrs[11];
	init_rank_scal_fn fn_irs = (init_rank_scal_fn)ptrs[12];
	init_all_fn fn_ia = (init_all_fn)ptrs[13];
	split_fn fn_split = (split_fn)ptrs[14];
	destroy_fn fn_destroy = (destroy_fn)ptrs[15];

	void *stream = (void *)0x1000;
	void *comm = NULL;
	ncclUniqueId uid;
	memset(&uid, 0, sizeof(uid));
	int dev = 0;

	assert(fn_ar(NULL, NULL, 4, 0, 0, NULL, stream) == 0);
	assert(fn_broadcast(NULL, NULL, 4, 0, 0, NULL, stream) == 0);
	assert(fn_bcast(NULL, 4, 0, 0, NULL, stream) == 0);
	assert(fn_reduce(NULL, NULL, 4, 0, 0, 0, NULL, stream) == 0);
	assert(fn_ag(NULL, NULL, 4, 0, NULL, stream) == 0);
	assert(fn_rs(NULL, NULL, 4, 0, 0, NULL, stream) == 0);
	assert(fn_send(NULL, 4, 0, 1, NULL, stream) == 0);
	assert(fn_recv(NULL, 4, 0, 1, NULL, stream) == 0);
	assert(fn_ir(&comm, 2, uid, 0) == 0 && comm == (void *)0x1);
	assert(fn_irc(&comm, 2, uid, 0, NULL) == 0 && comm == (void *)0x2);
	assert(fn_irs(&comm, 2, 0, 1, &uid, NULL) == 0 && comm == (void *)0x3);
	assert(fn_ia(&comm, 1, &dev) == 0 && comm == (void *)0x4);
	assert(fn_split(comm, 0, 0, &comm, NULL) == 0 && comm == (void *)0x5);
	assert(fn_destroy(comm) == 0);

	assert((atomic_load(&st->flags) & FLAG_NCCL_SEEN) != 0);
	assert(atomic_load(&st->entered) == 14);
	assert(atomic_load(&st->issued) == 14);
	assert(atomic_load(call_mask) == (0xffffu & ~((1u << 8) | (1u << 9))));

	/* Grouped collectives count as a single outer gate transition. */
	assert(fn_gs() == 0);
	assert(atomic_load(&st->entered) == 15);
	assert(atomic_load(&st->issued) == 14);
	assert(fn_send(NULL, 4, 0, 1, NULL, stream) == 0);
	assert(fn_recv(NULL, 4, 0, 1, NULL, stream) == 0);
	assert(fn_ar(NULL, NULL, 4, 0, 0, NULL, stream) == 0);
	assert(fn_ge() == 0);
	assert(atomic_load(&st->entered) == 15);
	assert(atomic_load(&st->issued) == 15);
	assert(atomic_load(call_mask) == 0xffffu);
	assert(atomic_load(ar_calls) == 2);
	assert(atomic_load(gs_calls) == 1);
	assert(atomic_load(ge_calls) == 1);

	/* dlopen(NULL) returns the exported PLT gate wrapper unwrapped without overwriting cached pointers. */
	void *self_h = dlopen(NULL, RTLD_LAZY);
	assert(self_h != NULL);
	(void)dlerror();
	ar_fn self_ar = (ar_fn)dlsym(self_h, "ncclAllReduce");
	assert(self_ar != NULL && dlerror() == NULL);
	assert(sym_base((void *)self_ar) == gate_base);
	assert(self_ar != fn_ar);
	assert(self_ar(NULL, NULL, 4, 0, 0, NULL, stream) == 0);
	assert(atomic_load(&st->entered) == 16);
	assert(atomic_load(&st->issued) == 16);
	assert(atomic_load(ar_calls) == 3);
	assert(dlclose(self_h) == 0);

	/* MODE_HOLD freeze blocking, MODE_TARGET drain across group boundary, and MODE_OPEN resume. */
	write_cmd(MODE_HOLD, 2, 0);
	struct freeze_worker_args wa = { .ar = fn_ar, .gs = fn_gs, .ge = fn_ge };
	pthread_t th;
	assert(pthread_create(&th, NULL, freeze_worker, &wa) == 0);
	wait_until_u32(&st->waiting, 1);
	usleep(30000);
	assert(atomic_load(&st->entered) == 16);
	assert(atomic_load(&st->issued) == 16);
	assert(atomic_load(ar_calls) == 3);

	write_cmd(MODE_TARGET, 2, 17);
	wait_until_u64(&st->issued, 17);
	wait_until_u32(&st->waiting, 1);
	wait_until_u64(&st->synced_at, 17);
	assert(atomic_load(ar_calls) == 4);
	assert(atomic_load(gs_calls) == 1);

	write_cmd(MODE_TARGET, 2, 18);
	wait_until_u64(&st->issued, 18);
	wait_until_u32(&st->waiting, 1);
	wait_until_u64(&st->synced_at, 18);
	assert(atomic_load(ar_calls) == 5);
	assert(atomic_load(gs_calls) == 2);
	assert(atomic_load(ge_calls) == 2);

	write_cmd(MODE_OPEN, 2, 0);
	assert(pthread_join(th, NULL) == 0);
	assert(atomic_load(&st->entered) == 19);
	assert(atomic_load(&st->issued) == 19);
	assert(atomic_load(&st->waiting) == 0);
	assert(atomic_load(ar_calls) == 6);

	/* Non-base dlmopen namespace must stay unwrapped and not overwrite the base cache. */
	void *lm_h = dlmopen(LM_ID_NEWLM, nccl_path, RTLD_NOW | RTLD_LOCAL);
	assert(lm_h != NULL);
	void *lm_ar = dlsym(lm_h, "ncclAllReduce");
	assert(lm_ar != NULL);
	assert(sym_base(lm_ar) != gate_base);
	assert(sym_base(lm_ar) != nccl_base);
	assert(dlclose(lm_h) == 0);

	/* Provider DSO stays retained after caller dlclose so cached function pointers stay valid. */
	assert(dlclose(nccl_h) == 0);
	void *probe = dlopen(nccl_path, RTLD_LAZY | RTLD_NOLOAD | RTLD_LOCAL);
	assert(probe != NULL);
	assert(dlclose(probe) == 0);
	assert(fn_ar(NULL, NULL, 4, 0, 0, NULL, stream) == 0);
	assert(atomic_load(&st->entered) == 20);
	assert(atomic_load(&st->issued) == 20);
	assert(atomic_load(ar_calls) == 7);
	assert((atomic_load(&st->flags) & FLAG_CONCURRENT_LAUNCH) == 0);
	assert((atomic_load(&st->flags) & FLAG_MULTI_PROVIDER) == 0);

	assert(dlclose(cudart_h) == 0);
	printf("PASS dlsym_local_gate\n");
}

static void *single_ar_worker(void *arg) {
	ar_fn fn_ar = (ar_fn)arg;
	assert(fn_ar(NULL, NULL, 4, 0, 0, NULL, (void *)0x2000) == 0);
	return NULL;
}

static void run_chain(const char *nccl_path, const char *drv_path, const char *label) {
	init_cmd_page();
	void *gate_base = NULL;
	struct gate_status *st = get_status(&gate_base);

	void *nccl_h = dlopen(nccl_path, RTLD_LOCAL | RTLD_NOW);
	void *drv_h = dlopen(drv_path, RTLD_LOCAL | RTLD_NOW);
	assert(nccl_h != NULL && drv_h != NULL);

	_Atomic int *stub_cuinit = (_Atomic int *)dlsym(RTLD_DEFAULT, "stub_cuinit_calls");
	_Atomic int *fake_cuinit = (_Atomic int *)dlsym(drv_h, "fake_cuinit_calls");
	_Atomic int *ar_calls = (_Atomic int *)dlsym(nccl_h, "fake_dlsym_ar_calls");
	assert(stub_cuinit != NULL && fake_cuinit != NULL && ar_calls != NULL);

	typedef int (*cu_init_fn)(unsigned int);
	typedef int (*cu_unwrapped_fn)(void);
	cu_init_fn cu_init = (cu_init_fn)dlsym(drv_h, "cuInit");
	cu_unwrapped_fn cu_unwrapped = (cu_unwrapped_fn)dlsym(drv_h, "cuUnwrapped");
	assert(cu_init != NULL && cu_unwrapped != NULL);
	assert(sym_base((void *)cu_init) == sym_base(stub_cuinit));
	assert(sym_base((void *)cu_unwrapped) == sym_base(fake_cuinit));
	assert(cu_init(0) == 0);
	assert(atomic_load(stub_cuinit) == 1);
	assert(atomic_load(fake_cuinit) == 1);
	assert(cu_unwrapped() == 42);

	ar_fn fn_ar = (ar_fn)dlsym(nccl_h, "ncclAllReduce");
	group_fn fn_gs = (group_fn)dlsym(nccl_h, "ncclGroupStart");
	group_fn fn_ge = (group_fn)dlsym(nccl_h, "ncclGroupEnd");
	assert(fn_ar != NULL && fn_gs != NULL && fn_ge != NULL);
	assert(sym_base((void *)fn_ar) == gate_base);
	assert(sym_base((void *)fn_gs) == gate_base);
	assert(sym_base((void *)fn_ge) == gate_base);
	void *def_ar = dlsym(RTLD_DEFAULT, "ncclAllReduce");
	assert(def_ar != NULL && sym_base(def_ar) == gate_base && def_ar != (void *)fn_ar);

	assert(fn_gs() == 0);
	assert(fn_ar(NULL, NULL, 4, 0, 0, NULL, (void *)0x2000) == 0);
	assert(fn_ge() == 0);
	assert(atomic_load(&st->entered) == 1);
	assert(atomic_load(&st->issued) == 1);
	assert(atomic_load(ar_calls) == 1);

	write_cmd(MODE_HOLD, 3, 0);
	pthread_t th;
	assert(pthread_create(&th, NULL, single_ar_worker, (void *)fn_ar) == 0);
	wait_until_u32(&st->waiting, 1);
	assert(atomic_load(&st->issued) == 1);
	assert(atomic_load(ar_calls) == 1);
	write_cmd(MODE_OPEN, 3, 0);
	assert(pthread_join(th, NULL) == 0);
	assert(atomic_load(&st->entered) == 2);
	assert(atomic_load(&st->issued) == 2);
	assert(atomic_load(ar_calls) == 2);
	assert((atomic_load(&st->flags) & (FLAG_CONCURRENT_LAUNCH | FLAG_MULTI_PROVIDER)) == 0);

	(void)dlerror();
	assert(dlsym(nccl_h, "ncclNoSuchSymbol") == NULL);
	assert(dlerror() != NULL);
	(void)dlerror();
	assert(dlsym(drv_h, "cuNoSuchSymbol") == NULL);
	assert(dlerror() != NULL);

	typedef pid_t (*getpid_fn)(void);
	getpid_fn gp = (getpid_fn)dlsym(RTLD_NEXT, "getpid");
	assert(gp != NULL && gp() == getpid());

	assert(dlclose(drv_h) == 0);
	assert(dlclose(nccl_h) == 0);
	printf("PASS dlsym_chain_%s\n", label);
}

static void run_reentrant_stub(const char *nccl_path) {
	init_cmd_page();
	void *gate_base = NULL;
	struct gate_status *st = get_status(&gate_base);

	void *nccl_h = dlopen(nccl_path, RTLD_LOCAL | RTLD_NOW);
	assert(nccl_h != NULL);

	_Atomic int *reent_calls = (_Atomic int *)dlsym(RTLD_DEFAULT, "reent_stub_calls");
	assert(reent_calls != NULL);

	ar_fn fn_ar = (ar_fn)dlsym(nccl_h, "ncclAllReduce");
	assert(fn_ar != NULL && sym_base((void *)fn_ar) == gate_base);
	assert(atomic_load(reent_calls) >= 1);

	get_ver_fn fn_ver = (get_ver_fn)dlsym(nccl_h, "ncclGetVersion");
	assert(fn_ver != NULL && sym_base((void *)fn_ver) != gate_base);
	int ver = 0;
	assert(fn_ver(&ver) == 0 && ver == 22105);

	assert(fn_ar(NULL, NULL, 4, 0, 0, NULL, (void *)0x3000) == 0);
	assert(atomic_load(&st->entered) == 1);
	assert(atomic_load(&st->issued) == 1);

	assert(dlclose(nccl_h) == 0);
	printf("PASS dlsym_reentrant_stub\n");
}

static void run_caller_scope(const char *plugin_path, const char *label) {
	void *plugin_h = dlopen(plugin_path, RTLD_NOW | RTLD_LOCAL);
	assert(plugin_h != NULL);

	/* Private dependency of an RTLD_LOCAL plugin must not be visible from main. */
	assert(dlsym(RTLD_DEFAULT, "scope_priv_secret") == NULL);

	typedef int (*int_fn)(void);
	int_fn lookup_def = (int_fn)dlsym(plugin_h, "plugin_lookup_default");
	int_fn lookup_next = (int_fn)dlsym(plugin_h, "plugin_lookup_next");
	assert(lookup_def != NULL && lookup_next != NULL);
	assert(lookup_def() == 777);
	assert(lookup_next() == 22);

	assert(dlclose(plugin_h) == 0);
	printf("PASS dlsym_caller_scope_%s\n", label);
}

#define STRESS_THREADS 12
#define STRESS_ITERS 200

struct stress_ctx {
	void *nccl_h;
	void *self_h;
	pthread_barrier_t start_bar;
	pthread_barrier_t phase1_done_bar;
	pthread_barrier_t hold_go_bar;
};

struct stress_arg {
	struct stress_ctx *ctx;
	int tid;
};

static void *stress_worker(void *raw) {
	struct stress_arg *a = (struct stress_arg *)raw;
	struct stress_ctx *ctx = a->ctx;

	/* Race all threads into cold dlsym initialization and provider retention. */
	pthread_barrier_wait(&ctx->start_bar);

	for (int i = 0; i < STRESS_ITERS; i++) {
		const char *name = kGatedNames[(size_t)(i + a->tid) % 16u];
		(void)dlerror();
		void *p = dlsym(ctx->nccl_h, name);
		assert(p != NULL);
		assert(dlerror() == NULL);
		void *def_p = dlsym(RTLD_DEFAULT, name);
		assert(def_p != NULL && sym_base(p) == sym_base(def_p) && p != def_p);

		ar_fn fn_ar = (ar_fn)dlsym(ctx->nccl_h, "ncclAllReduce");
		assert(fn_ar != NULL);
		void *self_ar = dlsym(ctx->self_h, "ncclAllReduce");
		assert(self_ar != NULL && sym_base(self_ar) == sym_base((void *)fn_ar) && self_ar != (void *)fn_ar);

		get_ver_fn fn_ver = (get_ver_fn)dlsym(ctx->nccl_h, "ncclGetVersion");
		int ver = 0;
		assert(fn_ver != NULL && fn_ver(&ver) == 0 && ver == 22105);

		(void)dlerror();
		assert(dlsym(ctx->nccl_h, "ncclMissingSym") == NULL);
		assert(dlerror() != NULL);

		void *stream = (void *)(uintptr_t)(0x4000u + (unsigned)a->tid * 0x10u);
		if ((i & 1) == 0) {
			assert(fn_ar(NULL, NULL, 4, 0, 0, NULL, stream) == 0);
		} else {
			group_fn fn_gs = (group_fn)dlsym(ctx->nccl_h, "ncclGroupStart");
			group_fn fn_ge = (group_fn)dlsym(ctx->nccl_h, "ncclGroupEnd");
			assert(fn_gs != NULL && fn_ge != NULL);
			assert(fn_gs() == 0);
			assert(fn_ar(NULL, NULL, 4, 0, 0, NULL, stream) == 0);
			assert(fn_ge() == 0);
		}
	}

	pthread_barrier_wait(&ctx->phase1_done_bar);
	pthread_barrier_wait(&ctx->hold_go_bar);

	/* Phase 2: all threads resolve and park under MODE_HOLD, then resume with re-entrant bcast. */
	bcast_old_fn fn_bcast = (bcast_old_fn)dlsym(ctx->nccl_h, "ncclBcast");
	assert(fn_bcast != NULL);
	assert(fn_bcast(NULL, 4, 0, 0, NULL, (void *)0x5000) == 0);
	return NULL;
}

static void run_stress(const char *nccl_path, const char *label) {
	init_cmd_page();
	struct stress_ctx ctx;
	/* Avoid calling dlsym before spawning threads so all 12 race on cold caches. */
	ctx.nccl_h = dlopen(nccl_path, RTLD_LOCAL | RTLD_NOW);
	ctx.self_h = dlopen(NULL, RTLD_LAZY);
	assert(ctx.nccl_h != NULL && ctx.self_h != NULL);
	assert(pthread_barrier_init(&ctx.start_bar, NULL, STRESS_THREADS) == 0);
	assert(pthread_barrier_init(&ctx.phase1_done_bar, NULL, STRESS_THREADS + 1) == 0);
	assert(pthread_barrier_init(&ctx.hold_go_bar, NULL, STRESS_THREADS + 1) == 0);

	pthread_t th[STRESS_THREADS];
	struct stress_arg args[STRESS_THREADS];
	for (int i = 0; i < STRESS_THREADS; i++) {
		args[i].ctx = &ctx;
		args[i].tid = i;
		assert(pthread_create(&th[i], NULL, stress_worker, &args[i]) == 0);
	}

	pthread_barrier_wait(&ctx.phase1_done_bar);

	void *gate_base = NULL;
	struct gate_status *st = get_status(&gate_base);
	uint64_t phase1_total = (uint64_t)STRESS_THREADS * (uint64_t)STRESS_ITERS;
	assert(atomic_load(&st->entered) == phase1_total);
	assert(atomic_load(&st->issued) == phase1_total);
	assert(sym_base(dlsym(ctx.nccl_h, "ncclAllReduce")) == gate_base);

	/* Enable re-entrant ncclBcast -> ncclBroadcast after phase 1 cached all 16 symbols. */
	_Atomic int *reent = (_Atomic int *)dlsym(ctx.nccl_h, "fake_dlsym_reentrant");
	assert(reent != NULL);
	atomic_store(reent, 1);

	write_cmd(MODE_HOLD, 4, 0);
	pthread_barrier_wait(&ctx.hold_go_bar);

	wait_until_u32(&st->waiting, STRESS_THREADS);
	usleep(20000);
	assert(atomic_load(&st->entered) == phase1_total);
	assert(atomic_load(&st->issued) == phase1_total);

	write_cmd(MODE_OPEN, 4, 0);
	for (int i = 0; i < STRESS_THREADS; i++) {
		assert(pthread_join(th[i], NULL) == 0);
	}
	uint64_t expected = phase1_total + STRESS_THREADS;
	assert(atomic_load(&st->entered) == expected);
	assert(atomic_load(&st->issued) == expected);
	assert(atomic_load(&st->waiting) == 0);
	_Atomic int *ar_calls = (_Atomic int *)dlsym(ctx.nccl_h, "fake_dlsym_ar_calls");
	assert(ar_calls != NULL && (uint64_t)atomic_load(ar_calls) == phase1_total);
	assert((atomic_load(&st->flags) & FLAG_MULTI_PROVIDER) == 0);

	pthread_barrier_destroy(&ctx.start_bar);
	pthread_barrier_destroy(&ctx.phase1_done_bar);
	pthread_barrier_destroy(&ctx.hold_go_bar);
	assert(dlclose(ctx.self_h) == 0);
	assert(dlclose(ctx.nccl_h) == 0);
	printf("PASS dlsym_stress_%s\n", label);
}

static void assert_fork_preserves_multi_provider(struct gate_status *st) {
	pid_t pid = fork();
	assert(pid >= 0);
	if (pid == 0) {
		uint32_t f = atomic_load(&st->flags);
		if ((f & FLAG_MULTI_PROVIDER) == 0u || (f & FLAG_NCCL_SEEN) != 0u) {
			_exit(11);
		}
		if (atomic_load(&st->entered) != 0u || atomic_load(&st->issued) != 0u) {
			_exit(12);
		}
		_exit(0);
	}
	int wstatus = 0;
	assert(waitpid(pid, &wstatus, 0) == pid);
	assert(WIFEXITED(wstatus) && WEXITSTATUS(wstatus) == 0);
}

static void run_multi_provider_direct_first(const char *path_a, const char *path_b,
					    const char *plugin_a, const char *plugin_b) {
	init_cmd_page();
	void *gate_base = NULL;
	struct gate_status *st = get_status(&gate_base);

	void *ha = dlopen(path_a, RTLD_LOCAL | RTLD_NOW);
	void *hb = dlopen(path_b, RTLD_LOCAL | RTLD_NOW);
	void *hpa = dlopen(plugin_a, RTLD_LOCAL | RTLD_NOW);
	void *hpb = dlopen(plugin_b, RTLD_LOCAL | RTLD_NOW);
	assert(ha != NULL && hb != NULL && hpa != NULL && hpb != NULL);

	_Atomic int *a_ar = (_Atomic int *)dlsym(ha, "prov_ar_calls");
	_Atomic int *a_bc = (_Atomic int *)dlsym(ha, "prov_bc_calls");
	_Atomic int *b_ar = (_Atomic int *)dlsym(hb, "prov_ar_calls");
	_Atomic int *b_bc = (_Atomic int *)dlsym(hb, "prov_bc_calls");
	ar_fn pa_ar = (ar_fn)dlsym(hpa, "plugin_call_ar");
	ar_fn pb_ar = (ar_fn)dlsym(hpb, "plugin_call_ar");
	assert(a_ar && a_bc && b_ar && b_bc && pa_ar && pb_ar);
	void *b_base = sym_base(b_ar);
	assert(sym_base(a_ar) != b_base && b_base != gate_base);

	/* Caller-scoped PLT call from pluginA resolves first to provider A. */
	assert(pa_ar(NULL, NULL, 4, 0, 0, NULL, (void *)0x1000) == 0);
	assert(atomic_load(a_ar) == 1 && atomic_load(b_ar) == 0);
	assert(atomic_load(&st->entered) == 1 && atomic_load(&st->issued) == 1);
	assert((atomic_load(&st->flags) & FLAG_MULTI_PROVIDER) == 0);

	/* Disjoint explicit lookup on provider B stays unwrapped and flags multi-provider. */
	(void)dlerror();
	bcast_new_fn b_bc_fn = (bcast_new_fn)dlsym(hb, "ncclBroadcast");
	assert(b_bc_fn != NULL && dlerror() == NULL);
	assert(sym_base((void *)b_bc_fn) == b_base);
	assert((atomic_load(&st->flags) & FLAG_MULTI_PROVIDER) != 0);
	assert(b_bc_fn(NULL, NULL, 4, 0, 0, NULL, (void *)0x1000) == 0);
	assert(atomic_load(b_bc) == 1 && atomic_load(a_bc) == 0);

	/* Same-symbol explicit lookup on B stays unwrapped; each plugin routes to its own provider. */
	(void)dlerror();
	ar_fn b_ar_fn = (ar_fn)dlsym(hb, "ncclAllReduce");
	assert(b_ar_fn != NULL && dlerror() == NULL && sym_base((void *)b_ar_fn) == b_base);
	assert(b_ar_fn(NULL, NULL, 4, 0, 0, NULL, (void *)0x1000) == 0);
	assert(atomic_load(b_ar) == 1 && atomic_load(a_ar) == 1);
	assert(pa_ar(NULL, NULL, 4, 0, 0, NULL, (void *)0x1000) == 0);
	assert(atomic_load(a_ar) == 2 && atomic_load(b_ar) == 1);
	assert(atomic_load(&st->entered) == 2 && atomic_load(&st->issued) == 2);
	assert(pb_ar(NULL, NULL, 4, 0, 0, NULL, (void *)0x1000) == 0);
	assert(atomic_load(a_ar) == 2 && atomic_load(b_ar) == 2);
	assert(atomic_load(&st->entered) == 3 && atomic_load(&st->issued) == 3);

	/* Unscoped RTLD_DEFAULT call from main fails closed without bumping counters. */
	ar_fn plt_ar = (ar_fn)dlsym(RTLD_DEFAULT, "ncclAllReduce");
	assert(plt_ar != NULL && sym_base((void *)plt_ar) == gate_base);
	assert(plt_ar(NULL, NULL, 4, 0, 0, NULL, (void *)0x1000) == 2);
	assert(atomic_load(a_ar) == 2 && atomic_load(b_ar) == 2);
	assert(atomic_load(&st->entered) == 3 && atomic_load(&st->issued) == 3);

	assert_fork_preserves_multi_provider(st);
	assert(dlclose(hpb) == 0);
	assert(dlclose(hpa) == 0);
	assert(dlopen(plugin_a, RTLD_NOLOAD | RTLD_LAZY | RTLD_LOCAL) == NULL);
	assert(dlopen(plugin_b, RTLD_NOLOAD | RTLD_LAZY | RTLD_LOCAL) == NULL);
	assert(dlclose(hb) == 0);
	assert(dlclose(ha) == 0);
	printf("PASS dlsym_multi_provider_direct_first\n");
}

static void run_multi_provider_explicit_first(const char *path_a, const char *path_b,
					      const char *plugin_a, const char *plugin_b) {
	init_cmd_page();
	void *gate_base = NULL;
	struct gate_status *st = get_status(&gate_base);

	void *ha = dlopen(path_a, RTLD_LOCAL | RTLD_NOW);
	void *hb = dlopen(path_b, RTLD_LOCAL | RTLD_NOW);
	void *hpa = dlopen(plugin_a, RTLD_LOCAL | RTLD_NOW);
	void *hpb = dlopen(plugin_b, RTLD_LOCAL | RTLD_NOW);
	assert(ha != NULL && hb != NULL && hpa != NULL && hpb != NULL);

	_Atomic int *a_ar = (_Atomic int *)dlsym(ha, "prov_ar_calls");
	_Atomic int *a_bc = (_Atomic int *)dlsym(ha, "prov_bc_calls");
	_Atomic int *b_ar = (_Atomic int *)dlsym(hb, "prov_ar_calls");
	_Atomic int *b_bc = (_Atomic int *)dlsym(hb, "prov_bc_calls");
	ar_fn pa_ar = (ar_fn)dlsym(hpa, "plugin_call_ar");
	bcast_new_fn pa_bc = (bcast_new_fn)dlsym(hpa, "plugin_call_bc");
	ar_fn pb_ar = (ar_fn)dlsym(hpb, "plugin_call_ar");
	assert(a_ar && a_bc && b_ar && b_bc && pa_ar && pa_bc && pb_ar);
	void *a_base = sym_base(a_ar);
	void *b_base = sym_base(b_ar);
	assert(a_base != b_base);

	/* Explicit lookup on B pins the private explicit wrapper to B. */
	(void)dlerror();
	ar_fn b_ar_fn = (ar_fn)dlsym(hb, "ncclAllReduce");
	assert(b_ar_fn != NULL && dlerror() == NULL && sym_base((void *)b_ar_fn) == gate_base);
	assert(b_ar_fn(NULL, NULL, 4, 0, 0, NULL, (void *)0x1000) == 0);
	assert(atomic_load(b_ar) == 1 && atomic_load(a_ar) == 0);
	assert(atomic_load(&st->entered) == 1 && atomic_load(&st->issued) == 1);
	assert((atomic_load(&st->flags) & FLAG_MULTI_PROVIDER) == 0);

	/* Disjoint PLT call from pluginA resolves to A and sets FLAG_MULTI_PROVIDER. */
	assert(pa_bc(NULL, NULL, 4, 0, 0, NULL, (void *)0x1000) == 0);
	assert(atomic_load(a_bc) == 1 && atomic_load(b_bc) == 0);
	assert((atomic_load(&st->flags) & FLAG_MULTI_PROVIDER) != 0);

	/* pluginA dispatches to A while explicit wrapper and pluginB dispatch to B. */
	assert(pa_ar(NULL, NULL, 4, 0, 0, NULL, (void *)0x1000) == 0);
	assert(atomic_load(a_ar) == 1 && atomic_load(b_ar) == 1);
	assert(b_ar_fn(NULL, NULL, 4, 0, 0, NULL, (void *)0x1000) == 0);
	assert(atomic_load(a_ar) == 1 && atomic_load(b_ar) == 2);
	assert(pb_ar(NULL, NULL, 4, 0, 0, NULL, (void *)0x1000) == 0);
	assert(atomic_load(a_ar) == 1 && atomic_load(b_ar) == 3);
	uint64_t entered_before = atomic_load(&st->entered);
	ar_fn plt_ar = (ar_fn)dlsym(RTLD_DEFAULT, "ncclAllReduce");
	assert(plt_ar != NULL && plt_ar != b_ar_fn);
	assert(plt_ar(NULL, NULL, 4, 0, 0, NULL, (void *)0x1000) == 2);
	assert(atomic_load(&st->entered) == entered_before);

	/* Subsequent explicit lookup on A stays unwrapped (no cross-dispatch to B). */
	(void)dlerror();
	bcast_new_fn a_bc_fn = (bcast_new_fn)dlsym(ha, "ncclBroadcast");
	assert(a_bc_fn != NULL && dlerror() == NULL && sym_base((void *)a_bc_fn) == a_base);
	assert(a_bc_fn(NULL, NULL, 4, 0, 0, NULL, (void *)0x1000) == 0);
	assert(atomic_load(a_bc) == 2 && atomic_load(b_bc) == 0);

	assert(dlclose(hpb) == 0);
	assert(dlclose(hpa) == 0);
	assert(dlopen(plugin_a, RTLD_NOLOAD | RTLD_LAZY | RTLD_LOCAL) == NULL);
	assert(dlopen(plugin_b, RTLD_NOLOAD | RTLD_LAZY | RTLD_LOCAL) == NULL);
	assert(dlclose(hb) == 0);
	assert(dlclose(ha) == 0);
	printf("PASS dlsym_multi_provider_explicit_first\n");
}

static void run_multi_provider_two_explicit(const char *path_1, const char *path_2, const char *label) {
	init_cmd_page();
	void *gate_base = NULL;
	struct gate_status *st = get_status(&gate_base);

	void *h1 = dlopen(path_1, RTLD_LOCAL | RTLD_NOW);
	void *h2 = dlopen(path_2, RTLD_LOCAL | RTLD_NOW);
	assert(h1 != NULL && h2 != NULL);
	_Atomic int *ar1 = (_Atomic int *)dlsym(h1, "prov_ar_calls");
	_Atomic int *bc1 = (_Atomic int *)dlsym(h1, "prov_bc_calls");
	_Atomic int *ar2 = (_Atomic int *)dlsym(h2, "prov_ar_calls");
	_Atomic int *bc2 = (_Atomic int *)dlsym(h2, "prov_bc_calls");
	assert(ar1 && bc1 && ar2 && bc2);
	void *base2 = sym_base(ar2);

	ar_fn fn_ar1 = (ar_fn)dlsym(h1, "ncclAllReduce");
	assert(fn_ar1 != NULL && sym_base((void *)fn_ar1) == gate_base);
	assert((atomic_load(&st->flags) & FLAG_MULTI_PROVIDER) == 0);
	assert(fn_ar1(NULL, NULL, 4, 0, 0, NULL, (void *)0x1000) == 0);
	assert(atomic_load(ar1) == 1 && atomic_load(ar2) == 0);

	(void)dlerror();
	bcast_new_fn fn_bc2 = (bcast_new_fn)dlsym(h2, "ncclBroadcast");
	assert(fn_bc2 != NULL && dlerror() == NULL && sym_base((void *)fn_bc2) == base2);
	assert((atomic_load(&st->flags) & FLAG_MULTI_PROVIDER) != 0);
	assert(fn_bc2(NULL, NULL, 4, 0, 0, NULL, (void *)0x1000) == 0);
	assert(atomic_load(bc2) == 1 && atomic_load(bc1) == 0);

	ar_fn fn_ar2 = (ar_fn)dlsym(h2, "ncclAllReduce");
	assert(fn_ar2 != NULL && sym_base((void *)fn_ar2) == base2);
	assert(fn_ar2(NULL, NULL, 4, 0, 0, NULL, (void *)0x1000) == 0);
	assert(atomic_load(ar2) == 1 && atomic_load(ar1) == 1);

	bcast_new_fn fn_bc1 = (bcast_new_fn)dlsym(h1, "ncclBroadcast");
	assert(fn_bc1 != NULL && sym_base((void *)fn_bc1) == gate_base);
	assert(fn_bc1(NULL, NULL, 4, 0, 0, NULL, (void *)0x1000) == 0);
	assert(atomic_load(bc1) == 1 && atomic_load(bc2) == 1);

	assert(dlclose(h2) == 0);
	assert(dlclose(h1) == 0);
	printf("PASS dlsym_multi_provider_two_explicit_%s\n", label);
}

static void run_lazy_retain_dlclose(const char *path_a, int with_explicit) {
	init_cmd_page();
	void *gate_base = NULL;
	struct gate_status *st = get_status(&gate_base);

	void *h = dlopen(path_a, RTLD_LOCAL | RTLD_NOW);
	assert(h != NULL);
	_Atomic int *a_ar = (_Atomic int *)dlsym(h, "prov_ar_calls");
	assert(a_ar != NULL);

	ar_fn plt_ar = (ar_fn)dlsym(RTLD_DEFAULT, "ncclAllReduce");
	assert(plt_ar != NULL && sym_base((void *)plt_ar) == gate_base);
	assert(plt_ar(NULL, NULL, 4, 0, 0, NULL, (void *)0x1000) == 0);
	assert(atomic_load(a_ar) == 1);

	ar_fn exp_ar = NULL;
	if (with_explicit) {
		(void)dlerror();
		exp_ar = (ar_fn)dlsym(h, "ncclAllReduce");
		assert(exp_ar != NULL && dlerror() == NULL);
		assert(sym_base((void *)exp_ar) == gate_base && exp_ar != plt_ar);
	}

	assert(dlclose(h) == 0);
	void *probe = dlopen(path_a, RTLD_NOLOAD | RTLD_LAZY | RTLD_LOCAL);
	assert(probe != NULL);
	assert(dlclose(probe) == 0);

	assert(plt_ar(NULL, NULL, 4, 0, 0, NULL, (void *)0x1000) == 0);
	if (with_explicit) {
		assert(exp_ar(NULL, NULL, 4, 0, 0, NULL, (void *)0x1000) == 0);
		assert(atomic_load(a_ar) == 3);
		assert(atomic_load(&st->entered) == 3 && atomic_load(&st->issued) == 3);
	} else {
		assert(atomic_load(a_ar) == 2);
		assert(atomic_load(&st->entered) == 2 && atomic_load(&st->issued) == 2);
	}
	assert((atomic_load(&st->flags) & FLAG_MULTI_PROVIDER) == 0);
	printf("PASS dlsym_lazy_retain_%s\n", with_explicit ? "then_explicit" : "only");
}

static void run_retain_failure(const char *custom_path, const char *global_path) {
	init_cmd_page();
	void *gate_base = NULL;
	struct gate_status *st = get_status(&gate_base);
	_Atomic int *fail_noload = (_Atomic int *)dlsym(RTLD_DEFAULT, "fail_noload_enabled");
	assert(fail_noload != NULL);

	/* 1. Explicit lookup with failing RTLD_NOLOAD returns real unwrapped, flags, and does not cache. */
	void *h = dlopen(custom_path, RTLD_LOCAL | RTLD_NOW);
	assert(h != NULL);
	void *ver = dlsym(h, "ncclGetVersion");
	assert(ver != NULL);
	void *custom_base = sym_base(ver);
	atomic_store(fail_noload, 1);
	(void)dlerror();
	ar_fn raw_ar = (ar_fn)dlsym(h, "ncclAllReduce");
	assert(raw_ar != NULL && dlerror() == NULL);
	assert(sym_base((void *)raw_ar) == custom_base);
	assert((atomic_load(&st->flags) & FLAG_MULTI_PROVIDER) != 0);
	assert(raw_ar(NULL, NULL, 4, 0, 0, NULL, (void *)0x1000) == 0);
	assert(atomic_load(&st->entered) == 0);
	atomic_store(fail_noload, 0);
	assert(dlclose(h) == 0);
	assert(dlopen(custom_path, RTLD_NOLOAD | RTLD_LAZY | RTLD_LOCAL) == NULL);

	/* 2. Lazy PLT lookup with failing RTLD_NOLOAD does not publish a dangling cached pointer. */
	void *hg = dlopen(global_path, RTLD_GLOBAL | RTLD_NOW);
	assert(hg != NULL);
	ar_fn plt_ar = (ar_fn)dlsym(RTLD_DEFAULT, "ncclAllReduce");
	assert(plt_ar != NULL && sym_base((void *)plt_ar) == gate_base);
	atomic_store(fail_noload, 1);
	assert(plt_ar(NULL, NULL, 4, 0, 0, NULL, (void *)0x1000) == 0);
	atomic_store(fail_noload, 0);
	assert(dlclose(hg) == 0);
	assert(dlopen(global_path, RTLD_NOLOAD | RTLD_LAZY | RTLD_LOCAL) == NULL);
	/* Must return NCCL_SYSTEM_ERROR (2), not jump to an unloaded cached address. */
	assert(plt_ar(NULL, NULL, 4, 0, 0, NULL, (void *)0x1000) == 2);

	/* 3. Once retention succeeds again, explicit provider slot is still unpinned and adopts cleanly. */
	void *h3 = dlopen(custom_path, RTLD_LOCAL | RTLD_NOW);
	assert(h3 != NULL);
	(void)dlerror();
	ar_fn wrapped = (ar_fn)dlsym(h3, "ncclAllReduce");
	assert(wrapped != NULL && dlerror() == NULL && sym_base((void *)wrapped) == gate_base);
	assert(wrapped(NULL, NULL, 4, 0, 0, NULL, (void *)0x1000) == 0);
	assert(dlclose(h3) == 0);
	printf("PASS dlsym_retain_failure\n");
}

static void run_upstream_preload(const char *upstream_path, const char *nccl_path) {
	init_cmd_page();
	void *gate_base = NULL;
	struct gate_status *st = get_status(&gate_base);

	_Atomic int *up_calls = (_Atomic int *)dlsym(RTLD_DEFAULT, "upstream_ar_calls");
	assert(up_calls != NULL);
	void *up_base = sym_base(up_calls);
	assert(up_base != gate_base);

	void *nh = dlopen(nccl_path, RTLD_LOCAL | RTLD_NOW);
	assert(nh != NULL);
	_Atomic int *prov_ar = (_Atomic int *)dlsym(nh, "prov_ar_calls");
	assert(prov_ar != NULL);

	/* dlopen(NULL) finds upstream wrapper and must return it unwrapped (no recursion). */
	void *self_h = dlopen(NULL, RTLD_LAZY);
	assert(self_h != NULL);
	(void)dlerror();
	ar_fn self_ar = (ar_fn)dlsym(self_h, "ncclAllReduce");
	assert(self_ar != NULL && dlerror() == NULL && sym_base((void *)self_ar) == up_base);
	assert(self_ar(NULL, NULL, 4, 0, 0, NULL, (void *)0x1000) == 0);
	assert(atomic_load(up_calls) == 1 && atomic_load(prov_ar) == 1);
	assert(atomic_load(&st->entered) == 1 && atomic_load(&st->issued) == 1);
	assert(dlclose(self_h) == 0);

	/* Explicit handle to upstream LD_PRELOAD wrapper must also return unwrapped (no recursion). */
	void *up_h = dlopen(upstream_path, RTLD_NOLOAD | RTLD_LAZY);
	assert(up_h != NULL);
	(void)dlerror();
	ar_fn up_ar = (ar_fn)dlsym(up_h, "ncclAllReduce");
	assert(up_ar != NULL && dlerror() == NULL && sym_base((void *)up_ar) == up_base);
	assert(up_ar(NULL, NULL, 4, 0, 0, NULL, (void *)0x1000) == 0);
	assert(atomic_load(up_calls) == 2 && atomic_load(prov_ar) == 2);
	assert(atomic_load(&st->entered) == 2 && atomic_load(&st->issued) == 2);
	assert((atomic_load(&st->flags) & FLAG_MULTI_PROVIDER) == 0);
	assert(dlclose(up_h) == 0);
	assert(dlclose(nh) == 0);
	printf("PASS dlsym_upstream_preload\n");
}

static void run_plt_explicit_then_plugin(const char *path_a, const char *path_b,
					 const char *plugin_path, int explicit_is_b,
					 int want_exp, int want_plug, int want_flag,
					 const char *label) {
	init_cmd_page();
	void *gate_base = NULL;
	struct gate_status *st = get_status(&gate_base);

	void *ha = dlopen(path_a, RTLD_LOCAL | RTLD_NOW);
	void *hb = dlopen(path_b, RTLD_LOCAL | RTLD_NOW);
	void *hp = dlopen(plugin_path, RTLD_LOCAL | RTLD_NOW);
	assert(ha != NULL && hb != NULL && hp != NULL);

	destroy_fn exp_fn = (destroy_fn)dlsym(explicit_is_b ? hb : ha, "ncclCommDestroy");
	destroy_fn plug_fn = (destroy_fn)dlsym(hp, "plugin_call_destroy");
	assert(exp_fn != NULL && sym_base((void *)exp_fn) == gate_base);
	assert(plug_fn != NULL);

	assert(exp_fn(NULL) == want_exp);
	assert((atomic_load(&st->flags) & FLAG_MULTI_PROVIDER) == 0);
	assert(plug_fn(NULL) == want_plug);
	int got_flag = (atomic_load(&st->flags) & FLAG_MULTI_PROVIDER) != 0;
	assert(got_flag == want_flag);
	assert(atomic_load(&st->entered) == 2 && atomic_load(&st->issued) == 2);

	assert(dlclose(hp) == 0);
	assert(dlopen(plugin_path, RTLD_NOLOAD | RTLD_LAZY | RTLD_LOCAL) == NULL);
	assert(dlclose(hb) == 0);
	assert(dlclose(ha) == 0);
	printf("PASS plt_scope_%s\n", label);
}

static void run_plt_transitive(const char *path_a, const char *path_b,
			       const char *mid_path, const char *transit_path) {
	init_cmd_page();
	void *gate_base = NULL;
	struct gate_status *st = get_status(&gate_base);

	void *ha = dlopen(path_a, RTLD_LOCAL | RTLD_NOW);
	void *hb = dlopen(path_b, RTLD_LOCAL | RTLD_NOW);
	void *ht = dlopen(transit_path, RTLD_LOCAL | RTLD_NOW);
	assert(ha != NULL && hb != NULL && ht != NULL);

	destroy_fn tr_fn = (destroy_fn)dlsym(ht, "plugin_call_destroy");
	assert(tr_fn != NULL);
	assert(tr_fn(NULL) == 22);
	assert(tr_fn(NULL) == 22);
	assert((atomic_load(&st->flags) & FLAG_MULTI_PROVIDER) == 0);
	assert(atomic_load(&st->entered) == 2 && atomic_load(&st->issued) == 2);

	assert(dlclose(ht) == 0);
	assert(dlopen(transit_path, RTLD_NOLOAD | RTLD_LAZY | RTLD_LOCAL) == NULL);
	assert(dlopen(mid_path, RTLD_NOLOAD | RTLD_LAZY | RTLD_LOCAL) == NULL);
	assert(dlclose(hb) == 0);
	assert(dlclose(ha) == 0);
	printf("PASS plt_scope_transitive\n");
}

static void run_plt_warm_alternate(const char *path_a, const char *path_b,
				   const char *plugin_a, const char *plugin_b,
				   const char *label) {
	init_cmd_page();
	void *gate_base = NULL;
	struct gate_status *st = get_status(&gate_base);

	void *ha = dlopen(path_a, RTLD_LOCAL | RTLD_NOW);
	void *hb = dlopen(path_b, RTLD_LOCAL | RTLD_NOW);
	void *hpa = dlopen(plugin_a, RTLD_LOCAL | RTLD_NOW);
	void *hpb = dlopen(plugin_b, RTLD_LOCAL | RTLD_NOW);
	assert(ha != NULL && hb != NULL && hpa != NULL && hpb != NULL);

	destroy_fn pa = (destroy_fn)dlsym(hpa, "plugin_call_destroy");
	destroy_fn pb = (destroy_fn)dlsym(hpb, "plugin_call_destroy");
	assert(pa != NULL && pb != NULL);

	assert(pa(NULL) == 11);
	assert((atomic_load(&st->flags) & FLAG_MULTI_PROVIDER) == 0);
	assert(pb(NULL) == 22);
	assert((atomic_load(&st->flags) & FLAG_MULTI_PROVIDER) != 0);
	assert(pa(NULL) == 11);
	assert(pb(NULL) == 22);
	assert(atomic_load(&st->entered) == 4 && atomic_load(&st->issued) == 4);

	assert(dlclose(hpb) == 0);
	assert(dlclose(hpa) == 0);
	assert(dlopen(plugin_a, RTLD_NOLOAD | RTLD_LAZY | RTLD_LOCAL) == NULL);
	assert(dlopen(plugin_b, RTLD_NOLOAD | RTLD_LAZY | RTLD_LOCAL) == NULL);
	assert(dlclose(hb) == 0);
	assert(dlclose(ha) == 0);
	printf("PASS plt_scope_%s\n", label);
}

static void run_plt_unload_cycles(const char *path_a, const char *path_b,
				  const char *plugin_a, const char *plugin_b) {
	init_cmd_page();
	void *gate_base = NULL;
	struct gate_status *st = get_status(&gate_base);

	void *ha = dlopen(path_a, RTLD_LOCAL | RTLD_NOW);
	void *hb = dlopen(path_b, RTLD_LOCAL | RTLD_NOW);
	assert(ha != NULL && hb != NULL);

	const int cycles = 100;
	for (int i = 0; i < cycles; i++) {
		const char *p = (i % 2 == 0) ? plugin_a : plugin_b;
		int want = (i % 2 == 0) ? 11 : 22;
		void *hp = dlopen(p, RTLD_LOCAL | RTLD_NOW);
		assert(hp != NULL);
		destroy_fn fn = (destroy_fn)dlsym(hp, "plugin_call_destroy");
		assert(fn != NULL);
		assert(fn(NULL) == want);
		assert(dlclose(hp) == 0);
		assert(dlopen(p, RTLD_NOLOAD | RTLD_LAZY | RTLD_LOCAL) == NULL);
	}
	assert((atomic_load(&st->flags) & FLAG_MULTI_PROVIDER) != 0);
	assert(atomic_load(&st->entered) == (uint64_t)cycles);
	assert(atomic_load(&st->issued) == (uint64_t)cycles);

	assert(dlclose(hb) == 0);
	assert(dlclose(ha) == 0);
	printf("PASS plt_scope_unload_cycles\n");
}

static void run_plt_unscoped_ambiguous(const char *path_a, const char *path_b,
				       const char *tail_plugin) {
	alarm(10);
	init_cmd_page();
	void *gate_base = NULL;
	struct gate_status *st = get_status(&gate_base);

	void *ha = dlopen(path_a, RTLD_LOCAL | RTLD_NOW);
	void *hb = dlopen(path_b, RTLD_LOCAL | RTLD_NOW);
	assert(ha != NULL && hb != NULL);
	_Atomic int *a_ar = (_Atomic int *)dlsym(ha, "prov_ar_calls");
	_Atomic int *b_ar = (_Atomic int *)dlsym(hb, "prov_ar_calls");
	assert(a_ar != NULL && b_ar != NULL);
	assert((atomic_load(&st->flags) & FLAG_MULTI_PROVIDER) == 0);

	if (tail_plugin != NULL) {
		void *ht = dlopen(tail_plugin, RTLD_LOCAL | RTLD_NOW);
		assert(ht != NULL);
		destroy_fn tail_fn = (destroy_fn)dlsym(ht, "plugin_tail_destroy");
		assert(tail_fn != NULL);
		assert(tail_fn(NULL) == 2);
		assert(dlclose(ht) == 0);
		assert(dlopen(tail_plugin, RTLD_NOLOAD | RTLD_LAZY | RTLD_LOCAL) == NULL);
	} else {
		ar_fn plt_ar = (ar_fn)dlsym(RTLD_DEFAULT, "ncclAllReduce");
		assert(plt_ar != NULL && sym_base((void *)plt_ar) == gate_base);
		assert(plt_ar(NULL, NULL, 4, 0, 0, NULL, (void *)0x1000) == 2);
	}
	assert((atomic_load(&st->flags) & FLAG_MULTI_PROVIDER) != 0);
	assert((atomic_load(&st->flags) & FLAG_NCCL_SEEN) == 0);
	assert(atomic_load(a_ar) == 0 && atomic_load(b_ar) == 0);
	assert(atomic_load(&st->entered) == 0 && atomic_load(&st->issued) == 0);
	assert(atomic_load(&st->waiting) == 0);

	/* Group wrappers must also fail closed without blocking or bumping counters under MODE_HOLD. */
	write_cmd(MODE_HOLD, 1, 0);
	group_fn gs = (group_fn)dlsym(RTLD_DEFAULT, "ncclGroupStart");
	group_fn ge = (group_fn)dlsym(RTLD_DEFAULT, "ncclGroupEnd");
	assert(gs != NULL && ge != NULL);
	assert(gs() == 2);
	assert(ge() == 2);
	assert((atomic_load(&st->flags) & FLAG_NCCL_SEEN) == 0);
	assert(atomic_load(&st->entered) == 0 && atomic_load(&st->issued) == 0);
	assert(atomic_load(&st->waiting) == 0);

	assert(dlclose(hb) == 0);
	assert(dlclose(ha) == 0);
	alarm(0);
	printf("PASS plt_unscoped_ambiguous_%s\n", tail_plugin != NULL ? "tailcall" : "main");
}

static void run_selective_retain_unscoped(const char *path_a, int in_hold) {
	alarm(10);
	init_cmd_page();
	void *gate_base = NULL;
	struct gate_status *st = get_status(&gate_base);

	_Atomic int *allow_hits = (_Atomic int *)dlsym(RTLD_DEFAULT, "fail_noload_allow_hits");
	_Atomic int *blocked = (_Atomic int *)dlsym(RTLD_DEFAULT, "fail_noload_blocked");
	const char *volatile *substr = (const char *volatile *)dlsym(RTLD_DEFAULT, "fail_noload_substr");
	assert(allow_hits != NULL && blocked != NULL && substr != NULL);

	void *ha = dlopen(path_a, RTLD_LOCAL | RTLD_NOW);
	assert(ha != NULL);
	_Atomic int *a_ar = (_Atomic int *)dlsym(ha, "prov_ar_calls");
	assert(a_ar != NULL);

	if (in_hold) {
		write_cmd(MODE_HOLD, 1, 0);
	}
	/* Allow the Step 3 probe dlopen(RTLD_NOLOAD), then fail retain_nccl_provider's dlopen. */
	*substr = path_a;
	atomic_store(blocked, 0);
	atomic_store(allow_hits, 1);

	ar_fn plt_ar = (ar_fn)dlsym(RTLD_DEFAULT, "ncclAllReduce");
	assert(plt_ar != NULL && sym_base((void *)plt_ar) == gate_base);
	assert(plt_ar(NULL, NULL, 4, 0, 0, NULL, (void *)0x1000) == 2);
	assert(atomic_load(blocked) >= 1);
	assert(atomic_load(a_ar) == 0);
	assert((atomic_load(&st->flags) & FLAG_MULTI_PROVIDER) != 0);
	assert((atomic_load(&st->flags) & FLAG_NCCL_SEEN) == 0);
	assert(atomic_load(&st->entered) == 0 && atomic_load(&st->issued) == 0);
	assert(atomic_load(&st->waiting) == 0);

	if (in_hold) {
		group_fn gs = (group_fn)dlsym(RTLD_DEFAULT, "ncclGroupStart");
		group_fn ge = (group_fn)dlsym(RTLD_DEFAULT, "ncclGroupEnd");
		destroy_fn pd = (destroy_fn)dlsym(RTLD_DEFAULT, "ncclCommDestroy");
		assert(gs() == 2 && ge() == 2 && pd(NULL) == 2);
		assert((atomic_load(&st->flags) & FLAG_NCCL_SEEN) == 0);
		assert(atomic_load(&st->entered) == 0 && atomic_load(&st->issued) == 0);
		assert(atomic_load(&st->waiting) == 0);
	}

	/* Provider must not be retained or leaked by the temporary Step 3 probe handle. */
	atomic_store(allow_hits, -1);
	*substr = NULL;
	assert(dlclose(ha) == 0);
	assert(dlopen(path_a, RTLD_NOLOAD | RTLD_LAZY | RTLD_LOCAL) == NULL);
	alarm(0);
	printf("PASS plt_selective_retain_unscoped_%s\n", in_hold ? "hold" : "open");
}

static void run_selective_retain_scoped(const char *path_a, const char *plugin_a) {
	init_cmd_page();
	void *gate_base = NULL;
	struct gate_status *st = get_status(&gate_base);

	_Atomic int *allow_hits = (_Atomic int *)dlsym(RTLD_DEFAULT, "fail_noload_allow_hits");
	_Atomic int *blocked = (_Atomic int *)dlsym(RTLD_DEFAULT, "fail_noload_blocked");
	const char *volatile *substr = (const char *volatile *)dlsym(RTLD_DEFAULT, "fail_noload_substr");
	assert(allow_hits != NULL && blocked != NULL && substr != NULL);

	void *hp = dlopen(plugin_a, RTLD_LOCAL | RTLD_NOW);
	assert(hp != NULL);
	destroy_fn pa = (destroy_fn)dlsym(hp, "plugin_call_destroy");
	assert(pa != NULL);

	/* Allow opening plugin_a's caller handle, but fail retaining its DT_NEEDED provider. */
	*substr = path_a;
	atomic_store(blocked, 0);
	atomic_store(allow_hits, 0);

	assert(pa(NULL) == 11);
	assert(atomic_load(blocked) == 1);
	assert((atomic_load(&st->flags) & FLAG_MULTI_PROVIDER) != 0);
	assert(atomic_load(&st->entered) == 1 && atomic_load(&st->issued) == 1);

	/* Second call must re-resolve (not served from TLS or global cache). */
	assert(pa(NULL) == 11);
	assert(atomic_load(blocked) == 2);
	assert(atomic_load(&st->entered) == 2 && atomic_load(&st->issued) == 2);

	atomic_store(allow_hits, -1);
	*substr = NULL;
	assert(dlclose(hp) == 0);
	assert(dlopen(plugin_a, RTLD_NOLOAD | RTLD_LAZY | RTLD_LOCAL) == NULL);
	assert(dlopen(path_a, RTLD_NOLOAD | RTLD_LAZY | RTLD_LOCAL) == NULL);

	destroy_fn plt_d = (destroy_fn)dlsym(RTLD_DEFAULT, "ncclCommDestroy");
	assert(plt_d != NULL && plt_d(NULL) == 2);
	assert(atomic_load(&st->entered) == 2 && atomic_load(&st->issued) == 2);
	printf("PASS plt_selective_retain_scoped\n");
}

struct destroy_thread_arg {
	destroy_fn fn;
	int rc;
};

static void *destroy_thread_worker(void *raw) {
	struct destroy_thread_arg *a = (struct destroy_thread_arg *)raw;
	a->rc = a->fn(NULL);
	return NULL;
}

static void run_plt_late_global(const char *path_a, const char *path_b,
				const char *plugin_b, const char *dummy_path) {
	init_cmd_page();
	struct gate_status *st = get_status(NULL);

	void *hb = dlopen(path_b, RTLD_LOCAL | RTLD_NOW);
	void *hpb = dlopen(plugin_b, RTLD_LOCAL | RTLD_NOW);
	assert(hb != NULL && hpb != NULL);
	destroy_fn pb_d = (destroy_fn)dlsym(hpb, "plugin_call_destroy");
	ar_fn pb_ar = (ar_fn)dlsym(hpb, "plugin_call_ar");
	_Atomic int *b_ar = (_Atomic int *)dlsym(hb, "prov_ar_calls");
	assert(pb_d != NULL && pb_ar != NULL && b_ar != NULL);

	/* First gated call binds plugin_b to its own RTLD_LOCAL provider B (PLT_MODE_SCOPED). */
	assert(pb_d(NULL) == 22);
	assert((atomic_load(&st->flags) & FLAG_MULTI_PROVIDER) == 0);

	/* Late RTLD_GLOBAL load of A must not rebind same thread, new thread, post-dlclose, or cold symbol. */
	void *ha = dlopen(path_a, RTLD_GLOBAL | RTLD_NOW);
	assert(ha != NULL);
	_Atomic int *a_ar = (_Atomic int *)dlsym(ha, "prov_ar_calls");
	assert(a_ar != NULL);

	assert(pb_d(NULL) == 22);

	struct destroy_thread_arg ta = {.fn = pb_d, .rc = -1};
	pthread_t th;
	assert(pthread_create(&th, NULL, destroy_thread_worker, &ta) == 0);
	assert(pthread_join(th, NULL) == 0);
	assert(ta.rc == 22);

	void *hd = dlopen(dummy_path, RTLD_LOCAL | RTLD_NOW);
	assert(hd != NULL && dlclose(hd) == 0);
	assert(pb_d(NULL) == 22);

	assert(pb_ar(NULL, NULL, 4, 0, 0, NULL, (void *)0x1000) == 0);
	assert(atomic_load(b_ar) == 1 && atomic_load(a_ar) == 0);
	assert((atomic_load(&st->flags) & FLAG_MULTI_PROVIDER) == 0);

	assert(dlclose(hpb) == 0);
	assert(dlclose(ha) == 0);
	assert(dlclose(hb) == 0);
	printf("PASS plt_late_global\n");
}

static void run_plt_early_global(const char *path_a, const char *plugin_b, const char *dummy_path) {
	init_cmd_page();
	struct gate_status *st = get_status(NULL);

	void *ha = dlopen(path_a, RTLD_GLOBAL | RTLD_NOW);
	void *hpb = dlopen(plugin_b, RTLD_LOCAL | RTLD_NOW);
	assert(ha != NULL && hpb != NULL);
	destroy_fn pb_d = (destroy_fn)dlsym(hpb, "plugin_call_destroy");
	assert(pb_d != NULL);

	assert(pb_d(NULL) == 11);
	void *hd = dlopen(dummy_path, RTLD_LOCAL | RTLD_NOW);
	assert(hd != NULL && dlclose(hd) == 0);
	assert(pb_d(NULL) == 11);
	assert((atomic_load(&st->flags) & FLAG_MULTI_PROVIDER) == 0);

	assert(dlclose(hpb) == 0);
	assert(dlclose(ha) == 0);
	printf("PASS plt_early_global\n");
}

static void run_plt_promote_local_to_global(const char *path_a, const char *path_b,
					    const char *plugin_a, const char *plugin_b,
					    const char *dummy_path) {
	init_cmd_page();
	struct gate_status *st = get_status(NULL);

	void *ha = dlopen(path_a, RTLD_LOCAL | RTLD_NOW);
	void *hb = dlopen(path_b, RTLD_LOCAL | RTLD_NOW);
	void *hpa = dlopen(plugin_a, RTLD_LOCAL | RTLD_NOW);
	void *hpb = dlopen(plugin_b, RTLD_LOCAL | RTLD_NOW);
	assert(ha != NULL && hb != NULL && hpa != NULL && hpb != NULL);
	destroy_fn pa = (destroy_fn)dlsym(hpa, "plugin_call_destroy");
	destroy_fn pb = (destroy_fn)dlsym(hpb, "plugin_call_destroy");
	assert(pa != NULL && pb != NULL);

	assert(pa(NULL) == 11);
	assert((atomic_load(&st->flags) & FLAG_MULTI_PROVIDER) == 0);
	assert(pb(NULL) == 22);
	assert((atomic_load(&st->flags) & FLAG_MULTI_PROVIDER) != 0);

	/* Promote A to RTLD_GLOBAL, then invalidate TLS slots via an unrelated dlclose. */
	void *hag = dlopen(path_a, RTLD_GLOBAL | RTLD_NOW);
	assert(hag != NULL);
	void *hd = dlopen(dummy_path, RTLD_LOCAL | RTLD_NOW);
	assert(hd != NULL && dlclose(hd) == 0);

	assert(pa(NULL) == 11);
	assert(pb(NULL) == 22);

	/* Even an unscoped call hitting promoted global A must not hijack plugin_b in SCOPED mode. */
	destroy_fn plt_d = (destroy_fn)dlsym(RTLD_DEFAULT, "ncclCommDestroy");
	assert(plt_d != NULL && plt_d(NULL) == 11);
	hd = dlopen(dummy_path, RTLD_LOCAL | RTLD_NOW);
	assert(hd != NULL && dlclose(hd) == 0);
	assert(pb(NULL) == 22);

	struct destroy_thread_arg ta = {.fn = pb, .rc = -1};
	pthread_t th;
	assert(pthread_create(&th, NULL, destroy_thread_worker, &ta) == 0);
	assert(pthread_join(th, NULL) == 0);
	assert(ta.rc == 22);

	assert(dlclose(hpb) == 0);
	assert(dlclose(hpa) == 0);
	assert(dlclose(hag) == 0);
	assert(dlclose(hb) == 0);
	assert(dlclose(ha) == 0);
	printf("PASS plt_promote_local_to_global\n");
}

static void run_plt_caller_noload_fail(const char *custom_a, const char *plugin_cb) {
	alarm(10);
	init_cmd_page();
	void *gate_base = NULL;
	struct gate_status *st = get_status(&gate_base);

	_Atomic int *allow_hits = (_Atomic int *)dlsym(RTLD_DEFAULT, "fail_noload_allow_hits");
	_Atomic int *blocked = (_Atomic int *)dlsym(RTLD_DEFAULT, "fail_noload_blocked");
	const char *volatile *substr = (const char *volatile *)dlsym(RTLD_DEFAULT, "fail_noload_substr");
	assert(allow_hits != NULL && blocked != NULL && substr != NULL);

	void *ha = dlopen(custom_a, RTLD_LOCAL | RTLD_NOW);
	void *hpb = dlopen(plugin_cb, RTLD_LOCAL | RTLD_NOW);
	assert(ha != NULL && hpb != NULL);
	destroy_fn exp_a = (destroy_fn)dlsym(ha, "ncclCommDestroy");
	destroy_fn pb = (destroy_fn)dlsym(hpb, "plugin_call_destroy");
	assert(exp_a != NULL && sym_base((void *)exp_a) == gate_base && pb != NULL);
	assert(exp_a(NULL) == 11);
	assert((atomic_load(&st->flags) & FLAG_MULTI_PROVIDER) == 0);
	assert(atomic_load(&st->entered) == 1 && atomic_load(&st->issued) == 1);

	/* Fail caller-handle NOLOAD under MODE_HOLD: must skip Step 3 custom fallback and fail before gate entry. */
	write_cmd(MODE_HOLD, 1, 0);
	*substr = plugin_cb;
	atomic_store(blocked, 0);
	atomic_store(allow_hits, 0);

	assert(pb(NULL) == 2);
	assert(atomic_load(blocked) == 1);
	assert((atomic_load(&st->flags) & FLAG_MULTI_PROVIDER) != 0);
	assert(atomic_load(&st->entered) == 1 && atomic_load(&st->issued) == 1);
	assert(atomic_load(&st->waiting) == 0);

	atomic_store(allow_hits, -1);
	*substr = NULL;
	assert(dlclose(hpb) == 0);
	assert(dlclose(ha) == 0);
	alarm(0);
	printf("PASS plt_caller_noload_fail\n");
}

static void run_plt_caller_noload_fail_scoped(const char *path_a, const char *plugin_ca, const char *plugin_cb) {
	alarm(10);
	init_cmd_page();
	struct gate_status *st = get_status(NULL);

	_Atomic int *allow_hits = (_Atomic int *)dlsym(RTLD_DEFAULT, "fail_noload_allow_hits");
	_Atomic int *blocked = (_Atomic int *)dlsym(RTLD_DEFAULT, "fail_noload_blocked");
	const char *volatile *substr = (const char *volatile *)dlsym(RTLD_DEFAULT, "fail_noload_substr");
	assert(allow_hits != NULL && blocked != NULL && substr != NULL);

	void *hpa = dlopen(plugin_ca, RTLD_LOCAL | RTLD_NOW);
	assert(hpa != NULL);
	destroy_fn pa = (destroy_fn)dlsym(hpa, "plugin_call_destroy");
	assert(pa != NULL && pa(NULL) == 11);
	assert((atomic_load(&st->flags) & FLAG_MULTI_PROVIDER) == 0);

	/* Load a late RTLD_GLOBAL provider; unverifiable caller in SCOPED mode must skip RTLD_NEXT. */
	void *hg = dlopen(path_a, RTLD_GLOBAL | RTLD_NOW);
	void *hpb = dlopen(plugin_cb, RTLD_LOCAL | RTLD_NOW);
	assert(hg != NULL && hpb != NULL);
	destroy_fn pb = (destroy_fn)dlsym(hpb, "plugin_call_destroy");
	assert(pb != NULL);

	*substr = plugin_cb;
	atomic_store(blocked, 0);
	atomic_store(allow_hits, 0);
	assert(pb(NULL) == 2);
	assert(atomic_load(blocked) == 1);
	assert((atomic_load(&st->flags) & FLAG_MULTI_PROVIDER) != 0);
	assert(atomic_load(&st->entered) == 1 && atomic_load(&st->issued) == 1);

	atomic_store(allow_hits, -1);
	*substr = NULL;
	assert(dlclose(hpb) == 0);
	assert(dlclose(hg) == 0);
	assert(dlclose(hpa) == 0);
	alarm(0);
	printf("PASS plt_caller_noload_fail_scoped\n");
}

static int vdso_seen_cb(struct dl_phdr_info *info, size_t size, void *data) {
	(void)size;
	if (info->dlpi_name != NULL && strstr(info->dlpi_name, "linux-vdso.so") != NULL) {
		*(int *)data = 1;
		return 1;
	}
	return 0;
}

static void run_plt_soname_alias(const char *alias_a, const char *alias_b) {
	init_cmd_page();
	struct gate_status *st = get_status(NULL);

	void *ha = dlopen(alias_a, RTLD_LOCAL | RTLD_NOW);
	assert(ha != NULL);
	void *hb = NULL;
	if (alias_b != NULL) {
		hb = dlopen(alias_b, RTLD_LOCAL | RTLD_NOW);
		assert(hb != NULL);
	}
	destroy_fn plt_d = (destroy_fn)dlsym(RTLD_DEFAULT, "ncclCommDestroy");
	assert(plt_d != NULL);
	if (alias_b == NULL) {
		int saw_vdso = 0;
		dl_iterate_phdr(vdso_seen_cb, &saw_vdso);
		assert(plt_d(NULL) == 11);
		assert((atomic_load(&st->flags) & FLAG_MULTI_PROVIDER) == 0);
		assert(atomic_load(&st->entered) == 1 && atomic_load(&st->issued) == 1);
		printf("PASS plt_soname_alias_single (vdso=%d)\n", saw_vdso);
	} else {
		assert(plt_d(NULL) == 2);
		assert((atomic_load(&st->flags) & FLAG_MULTI_PROVIDER) != 0);
		assert((atomic_load(&st->flags) & FLAG_NCCL_SEEN) == 0);
		assert(atomic_load(&st->entered) == 0 && atomic_load(&st->issued) == 0);
		assert(dlclose(hb) == 0);
		printf("PASS plt_soname_alias_double\n");
	}
	assert(dlclose(ha) == 0);
}

static void run_plt_phdr_inject(const char *path_a, int want_rc, int want_flag, const char *label) {
	init_cmd_page();
	struct gate_status *st = get_status(NULL);

	_Atomic int *enabled = (_Atomic int *)dlsym(RTLD_DEFAULT, "phdr_inject_enabled");
	_Atomic int *hits = (_Atomic int *)dlsym(RTLD_DEFAULT, "phdr_inject_hits");
	assert(enabled != NULL && hits != NULL);

	void *ha = dlopen(path_a, RTLD_LOCAL | RTLD_NOW);
	assert(ha != NULL);
	destroy_fn plt_d = (destroy_fn)dlsym(RTLD_DEFAULT, "ncclCommDestroy");
	assert(plt_d != NULL);

	atomic_store(hits, 0);
	atomic_store(enabled, 1);
	int rc = plt_d(NULL);
	atomic_store(enabled, 0);

	assert(atomic_load(hits) >= 1);
	assert(rc == want_rc);
	int got_flag = (atomic_load(&st->flags) & FLAG_MULTI_PROVIDER) != 0;
	assert(got_flag == want_flag);
	uint64_t want_entered = (want_rc == 2) ? 0u : 1u;
	assert(atomic_load(&st->entered) == want_entered && atomic_load(&st->issued) == want_entered);

	assert(dlclose(ha) == 0);
	printf("PASS plt_phdr_inject_%s\n", label);
}

struct min_stack_arg {
	destroy_fn d_fn;
	ar_fn ar_fn;
	int d_rc;
	int ar_rc;
};

static void *min_stack_worker(void *raw) {
	struct min_stack_arg *a = (struct min_stack_arg *)raw;
	a->d_rc = a->d_fn(NULL);
	a->ar_rc = a->ar_fn(NULL, NULL, 4, 0, 0, NULL, (void *)0x1000);
	return NULL;
}

static void run_plt_min_stack_thread(const char *path_a, const char *plugin_b) {
	init_cmd_page();
	struct gate_status *st = get_status(NULL);

	void *ha = dlopen(path_a, RTLD_GLOBAL | RTLD_NOW);
	void *hpb = dlopen(plugin_b, RTLD_LOCAL | RTLD_NOW);
	assert(ha != NULL && hpb != NULL);
	destroy_fn pb_d = (destroy_fn)dlsym(hpb, "plugin_call_destroy");
	ar_fn pb_ar = (ar_fn)dlsym(hpb, "plugin_call_ar");
	assert(pb_d != NULL && pb_ar != NULL);

	/* Warm the global fast path and stream table before spawning a PTHREAD_STACK_MIN thread. */
	assert(pb_d(NULL) == 11);
	assert(pb_ar(NULL, NULL, 4, 0, 0, NULL, (void *)0x1000) == 0);

	pthread_attr_t attr;
	assert(pthread_attr_init(&attr) == 0);
	size_t stack_sz = (size_t)PTHREAD_STACK_MIN;
	assert(pthread_attr_setstacksize(&attr, stack_sz) == 0);

	struct min_stack_arg arg = {.d_fn = pb_d, .ar_fn = pb_ar, .d_rc = -1, .ar_rc = -1};
	pthread_t th;
	assert(pthread_create(&th, &attr, min_stack_worker, &arg) == 0);
	assert(pthread_attr_destroy(&attr) == 0);
	assert(pthread_join(th, NULL) == 0);
	assert(arg.d_rc == 11 && arg.ar_rc == 0);
	assert(atomic_load(&st->entered) == 4 && atomic_load(&st->issued) == 4);

	assert(dlclose(hpb) == 0);
	assert(dlclose(ha) == 0);
	printf("PASS plt_min_stack_thread (stack=%zu)\n", stack_sz);
}

struct fork_stress_ctx {
	destroy_fn fn;
	_Atomic int stop;
	_Atomic int ready;
	_Atomic long calls;
	_Atomic int bad;
};

static void *fork_stress_worker(void *raw) {
	struct fork_stress_ctx *ctx = (struct fork_stress_ctx *)raw;
	if (ctx->fn(NULL) != 11) {
		atomic_fetch_add(&ctx->bad, 1);
	}
	atomic_fetch_add(&ctx->ready, 1);
	while (atomic_load_explicit(&ctx->stop, memory_order_relaxed) == 0) {
		if (ctx->fn(NULL) != 11) {
			atomic_fetch_add(&ctx->bad, 1);
		}
		atomic_fetch_add_explicit(&ctx->calls, 1, memory_order_relaxed);
	}
	return NULL;
}

static void run_plt_fork_concurrent_dlopen(const char *plugin_a, const char *dummy_path) {
	init_cmd_page();
	signal(SIGALRM, SIG_DFL);
	void *hpa = dlopen(plugin_a, RTLD_LOCAL | RTLD_NOW);
	assert(hpa != NULL);
	destroy_fn pa = (destroy_fn)dlsym(hpa, "plugin_call_destroy");
	assert(pa != NULL && pa(NULL) == 11);

	const int nthreads = 6;
	const int nforks = 80;
	struct fork_stress_ctx ctx = {.fn = pa, .stop = 0, .ready = 0, .calls = 0, .bad = 0};
	pthread_t th[6];
	for (int i = 0; i < nthreads; i++) {
		assert(pthread_create(&th[i], NULL, fork_stress_worker, &ctx) == 0);
	}
	while (atomic_load(&ctx.ready) < nthreads || atomic_load(&ctx.calls) < 100) {
		usleep(200);
	}

	for (int i = 0; i < nforks; i++) {
		usleep(200);
		alarm(15);
		pid_t pid = fork();
		assert(pid >= 0);
		if (pid == 0) {
			alarm(3);
			void *hd = dlopen(dummy_path, RTLD_LOCAL | RTLD_NOW);
			if (hd == NULL) {
				_exit(21);
			}
			if (dlclose(hd) != 0) {
				_exit(22);
			}
			if (pa(NULL) != 11) {
				_exit(23);
			}
			_exit(0);
		}
		alarm(0);
		int wstatus = 0;
		assert(waitpid(pid, &wstatus, 0) == pid);
		assert(WIFEXITED(wstatus) && WEXITSTATUS(wstatus) == 0);
	}

	atomic_store(&ctx.stop, 1);
	for (int i = 0; i < nthreads; i++) {
		assert(pthread_join(th[i], NULL) == 0);
	}
	assert(atomic_load(&ctx.bad) == 0);
	assert(dlclose(hpa) == 0);
	printf("PASS plt_fork_concurrent_dlopen\n");
}

static int g_early_atfork_registered = 0;
static int g_early_atfork_reg_rc = -1;
static void *g_early_atfork_handle = NULL;
static _Atomic int g_early_atfork_armed = 0;
static _Atomic int g_early_in_prepare = 0;
static _Atomic int g_early_other_ready = 0;
static _Atomic int g_early_other_started = 0;
static _Atomic int g_early_other_done = 0;
static _Atomic int g_early_other_rc = -1;
static int g_early_other_in_phdr = 0;
static _Atomic int g_early_other_blocked_before = 0;
static _Atomic int g_early_other_blocked_after = 0;
static _Atomic(void *) g_early_atfork_sym = NULL;

static void early_atfork_prepare(void) {
	if (atomic_exchange(&g_early_atfork_armed, 0) == 0) {
		return;
	}
	/*
	 * Registered from .preinit_array before the gate constructor, so POSIX runs
	 * this prepare handler after the gate's fork_prepare has locked g_walk_mu.
	 * Verify another thread stays excluded while this thread's cold explicit
	 * dlsym completes without self-deadlocking.
	 */
	atomic_store(&g_early_in_prepare, 1);
	while (atomic_load(&g_early_other_started) == 0) {
		usleep(100);
	}
	usleep(20000);
	atomic_store(&g_early_other_blocked_before, atomic_load(&g_early_other_done) == 0);
	void *sym = dlsym(g_early_atfork_handle, "ncclCommDestroy");
	atomic_store(&g_early_atfork_sym, sym);
	atomic_store(&g_early_other_blocked_after, atomic_load(&g_early_other_done) == 0);
}

static void early_atfork_lookup_only_prepare(void) {
	if (atomic_exchange(&g_early_atfork_armed, 0) == 0) {
		return;
	}
	/* No usleep or other cancellation point: only the mismatching cold dlsym. */
	void *sym = dlsym(g_early_atfork_handle, "ncclCommDestroy");
	atomic_store(&g_early_atfork_sym, sym);
}

#define EARLY_CACHED_CALLS 10
static _Atomic int g_early_cached_armed = 0;
static _Atomic int g_early_cached_extra_end = 0;
static ar_fn g_early_direct_ar = NULL;
static destroy_fn g_early_direct_destroy = NULL;
static group_fn g_early_direct_gs = NULL;
static group_fn g_early_direct_ge = NULL;
static ar_fn g_early_dlsym_ar = NULL;
static destroy_fn g_early_dlsym_destroy = NULL;
static group_fn g_early_dlsym_gs = NULL;
static group_fn g_early_dlsym_ge = NULL;
static _Atomic int g_early_cached_prep_rc[EARLY_CACHED_CALLS];
static _Atomic int g_early_cached_parent_rc[EARLY_CACHED_CALLS];
static _Atomic int g_early_cached_child_rc[EARLY_CACHED_CALLS];

static void early_atfork_cached_invoke(_Atomic int out[EARLY_CACHED_CALLS]) {
	int extra_end = atomic_load(&g_early_cached_extra_end);
	atomic_store(&out[0], g_early_direct_ar(NULL, NULL, 4, 0, 0, NULL, (void *)0x3000));
	atomic_store(&out[1], g_early_direct_destroy(NULL));
	atomic_store(&out[2], g_early_direct_gs());
	atomic_store(&out[3], g_early_direct_ge());
	atomic_store(&out[4], g_early_dlsym_ar(NULL, NULL, 4, 0, 0, NULL, (void *)0x4000));
	atomic_store(&out[5], g_early_dlsym_destroy(NULL));
	atomic_store(&out[6], g_early_dlsym_gs());
	atomic_store(&out[7], g_early_dlsym_ge());
	atomic_store(&out[8], extra_end ? g_early_direct_ge() : g_early_direct_gs());
	atomic_store(&out[9], extra_end ? g_early_dlsym_ge() : g_early_dlsym_gs());
}

static void early_atfork_cached_prepare(void) {
	if (atomic_load(&g_early_cached_armed) != 0) {
		early_atfork_cached_invoke(g_early_cached_prep_rc);
	}
}

static void early_atfork_cached_parent(void) {
	if (atomic_load(&g_early_cached_armed) != 0) {
		early_atfork_cached_invoke(g_early_cached_parent_rc);
	}
}

static void early_atfork_cached_child(void) {
	if (atomic_load(&g_early_cached_armed) != 0) {
		early_atfork_cached_invoke(g_early_cached_child_rc);
	}
}

static void early_atfork_preinit(int argc, char **argv, char **envp) {
	(void)argc;
	(void)argv;
	if (envp == NULL) {
		return;
	}
	for (char **e = envp; *e != NULL; e++) {
		if (strcmp(*e, "TEST_CASE=plt_fork_early_atfork_dlsym") == 0 ||
		    strcmp(*e, "TEST_CASE=plt_fork_early_atfork_foreign_phdr") == 0) {
			g_early_atfork_registered = 1;
			g_early_atfork_reg_rc = pthread_atfork(early_atfork_prepare, NULL, NULL);
			return;
		}
		if (strcmp(*e, "TEST_CASE=plt_fork_early_atfork_cached_wrappers") == 0) {
			g_early_atfork_registered = 1;
			g_early_atfork_reg_rc = pthread_atfork(early_atfork_cached_prepare,
							       early_atfork_cached_parent,
							       early_atfork_cached_child);
			return;
		}
		if (strcmp(*e, "TEST_CASE=plt_fork_cancel_atfork_mismatch") == 0) {
			g_early_atfork_registered = 1;
			g_early_atfork_reg_rc = pthread_atfork(early_atfork_lookup_only_prepare, NULL, NULL);
			return;
		}
	}
}

__attribute__((section(".preinit_array"), used))
static void (*g_early_atfork_preinit_ptr)(int, char **, char **) = early_atfork_preinit;

static int early_atfork_foreign_phdr_cb(struct dl_phdr_info *info, size_t size, void *data) {
	(void)info;
	(void)size;
	destroy_fn pa = (destroy_fn)data;
	atomic_store(&g_early_other_started, 1);
	int rc = pa(NULL);
	atomic_store(&g_early_other_rc, rc);
	atomic_store(&g_early_other_done, 1);
	return 1;
}

static void *early_atfork_other_worker(void *raw) {
	destroy_fn pa = (destroy_fn)raw;
	if (pa(NULL) != 11) {
		atomic_store(&g_early_other_rc, -2);
		atomic_store(&g_early_other_ready, 1);
		return NULL;
	}
	atomic_store(&g_early_other_ready, 1);
	while (atomic_load(&g_early_in_prepare) == 0) {
		usleep(100);
	}
	if (g_early_other_in_phdr) {
		(void)dl_iterate_phdr(early_atfork_foreign_phdr_cb, (void *)pa);
		return NULL;
	}
	atomic_store(&g_early_other_started, 1);
	int rc = pa(NULL);
	atomic_store(&g_early_other_rc, rc);
	atomic_store(&g_early_other_done, 1);
	return NULL;
}

static void run_plt_fork_early_atfork_dlsym(const char *path_a, const char *plugin_a,
					    int in_foreign_phdr, const char *label) {
	init_cmd_page();
	signal(SIGALRM, SIG_DFL);
	assert(g_early_atfork_registered == 1 && g_early_atfork_reg_rc == 0);
	g_early_other_in_phdr = in_foreign_phdr;

	void *gate_base = NULL;
	struct gate_status *st = get_status(&gate_base);
	void *ha = dlopen(path_a, RTLD_LOCAL | RTLD_NOW);
	void *hpa = dlopen(plugin_a, RTLD_LOCAL | RTLD_NOW);
	assert(ha != NULL && hpa != NULL);
	destroy_fn pa = (destroy_fn)dlsym(hpa, "plugin_call_destroy");
	assert(pa != NULL);

	pthread_t other;
	assert(pthread_create(&other, NULL, early_atfork_other_worker, (void *)pa) == 0);
	while (atomic_load(&g_early_other_ready) == 0) {
		usleep(100);
	}
	assert(atomic_load(&g_early_other_rc) == -1);

	g_early_atfork_handle = ha;
	atomic_store(&g_early_atfork_armed, 1);
	alarm(10);
	pid_t pid = fork();
	assert(pid >= 0);
	if (pid == 0) {
		alarm(5);
		destroy_fn c_sym = (destroy_fn)atomic_load(&g_early_atfork_sym);
		if (c_sym == NULL || c_sym(NULL) != 11) {
			_exit(31);
		}
		if (dlsym(ha, "ncclBroadcast") == NULL) {
			_exit(32);
		}
		/*
		 * In the foreign-callback case, the worker deliberately holds glibc's
		 * dl_iterate_phdr lock across fork(), so this child inherits that
		 * foreign lock; verify scoped pa(NULL) in a follow-up fork below.
		 */
		if (!in_foreign_phdr && pa(NULL) != 11) {
			_exit(33);
		}
		if ((atomic_load(&st->flags) & FLAG_MULTI_PROVIDER) != 0) {
			_exit(34);
		}
		_exit(0);
	}
	int wstatus = 0;
	assert(waitpid(pid, &wstatus, 0) == pid);
	assert(WIFEXITED(wstatus) && WEXITSTATUS(wstatus) == 0);
	assert(pthread_join(other, NULL) == 0);
	if (in_foreign_phdr) {
		pid_t pid2 = fork();
		assert(pid2 >= 0);
		if (pid2 == 0) {
			alarm(5);
			_exit((dlsym(ha, "ncclBroadcast") != NULL && pa(NULL) == 11) ? 0 : 35);
		}
		int wstatus2 = 0;
		assert(waitpid(pid2, &wstatus2, 0) == pid2);
		assert(WIFEXITED(wstatus2) && WEXITSTATUS(wstatus2) == 0);
	}
	alarm(0);

	assert(atomic_load(&g_early_other_blocked_before) == 1);
	assert(atomic_load(&g_early_other_blocked_after) == 1);
	assert(atomic_load(&g_early_other_done) == 1 && atomic_load(&g_early_other_rc) == 11);
	destroy_fn sym = (destroy_fn)atomic_load(&g_early_atfork_sym);
	assert(sym != NULL && sym_base((void *)sym) == gate_base);
	assert(sym(NULL) == 11);
	assert(pa(NULL) == 11);
	assert((atomic_load(&st->flags) & FLAG_MULTI_PROVIDER) == 0);

	assert(dlclose(hpa) == 0);
	assert(dlclose(ha) == 0);
	printf("PASS %s\n", label);
}

static void run_early_cached_fork_round(struct gate_status *st, _Atomic int *prov_ar,
					int extra_end, int verify_child_open) {
	for (int i = 0; i < EARLY_CACHED_CALLS; i++) {
		atomic_store(&g_early_cached_prep_rc[i], -1);
		atomic_store(&g_early_cached_parent_rc[i], -1);
		atomic_store(&g_early_cached_child_rc[i], -1);
	}
	uint32_t flags_before = atomic_load(&st->flags);
	uint64_t ent_before = atomic_load(&st->entered);
	uint64_t iss_before = atomic_load(&st->issued);
	uint64_t syn_before = atomic_load(&st->synced_at);
	uint64_t parks_before = atomic_load(&st->parks);
	uint32_t streams_before = atomic_load(&st->stream_count);
	int ar_before = atomic_load(prov_ar);

	atomic_store(&g_early_cached_extra_end, extra_end);
	atomic_store(&g_early_cached_armed, 1);
	alarm(10);
	pid_t pid = fork();
	assert(pid >= 0);
	if (pid == 0) {
		alarm(5);
		for (int i = 0; i < EARLY_CACHED_CALLS; i++) {
			if (atomic_load(&g_early_cached_prep_rc[i]) != 2) {
				_exit(40 + i);
			}
			if (atomic_load(&g_early_cached_child_rc[i]) != 2) {
				_exit(60 + i);
			}
		}
		if (atomic_load(&st->entered) != 0 || atomic_load(&st->issued) != 0 ||
		    atomic_load(&st->waiting) != 0 || atomic_load(&st->stream_count) != 0 ||
		    atomic_load(prov_ar) != ar_before) {
			_exit(80);
		}
		if (verify_child_open) {
			if (g_early_direct_ar(NULL, NULL, 4, 0, 0, NULL, (void *)0x5000) != 0 ||
			    g_early_direct_destroy(NULL) != 11 ||
			    g_early_dlsym_ar(NULL, NULL, 4, 0, 0, NULL, (void *)0x6000) != 0 ||
			    g_early_dlsym_destroy(NULL) != 11 ||
			    g_early_direct_gs() != 0 || g_early_direct_ge() != 0 ||
			    g_early_dlsym_gs() != 0 || g_early_dlsym_ge() != 0) {
				_exit(81);
			}
			if (atomic_load(&st->entered) != 6 || atomic_load(&st->issued) != 6) {
				_exit(82);
			}
		}
		_exit(0);
	}
	atomic_store(&g_early_cached_armed, 0);
	int wstatus = 0;
	assert(waitpid(pid, &wstatus, 0) == pid);
	alarm(0);
	assert(WIFEXITED(wstatus) && WEXITSTATUS(wstatus) == 0);

	for (int i = 0; i < EARLY_CACHED_CALLS; i++) {
		assert(atomic_load(&g_early_cached_prep_rc[i]) == 2);
		assert(atomic_load(&g_early_cached_parent_rc[i]) == 2);
	}
	assert(atomic_load(&st->flags) == flags_before);
	assert(atomic_load(&st->entered) == ent_before);
	assert(atomic_load(&st->issued) == iss_before);
	assert(atomic_load(&st->synced_at) == syn_before);
	assert(atomic_load(&st->parks) == parks_before);
	assert(atomic_load(&st->waiting) == 0);
	assert(atomic_load(&st->stream_count) == streams_before);
	assert(atomic_load(prov_ar) == ar_before);
}

static void run_plt_fork_early_atfork_cached_wrappers(const char *path_a) {
	init_cmd_page();
	signal(SIGALRM, SIG_DFL);
	assert(g_early_atfork_registered == 1 && g_early_atfork_reg_rc == 0);

	void *gate_base = NULL;
	struct gate_status *st = get_status(&gate_base);
	void *ha = dlopen(path_a, RTLD_GLOBAL | RTLD_NOW);
	assert(ha != NULL);
	_Atomic int *prov_ar = (_Atomic int *)dlsym(ha, "prov_ar_calls");
	_Atomic int *phdr_calls = (_Atomic int *)dlsym(RTLD_DEFAULT, "guard_phdr_calls");
	assert(prov_ar != NULL && phdr_calls != NULL);

	g_early_dlsym_ar = (ar_fn)dlsym(ha, "ncclAllReduce");
	g_early_dlsym_destroy = (destroy_fn)dlsym(ha, "ncclCommDestroy");
	g_early_dlsym_gs = (group_fn)dlsym(ha, "ncclGroupStart");
	g_early_dlsym_ge = (group_fn)dlsym(ha, "ncclGroupEnd");
	g_early_direct_ar = (ar_fn)dlsym(RTLD_DEFAULT, "ncclAllReduce");
	g_early_direct_destroy = (destroy_fn)dlsym(RTLD_DEFAULT, "ncclCommDestroy");
	g_early_direct_gs = (group_fn)dlsym(RTLD_DEFAULT, "ncclGroupStart");
	g_early_direct_ge = (group_fn)dlsym(RTLD_DEFAULT, "ncclGroupEnd");
	assert(sym_base((void *)g_early_dlsym_ar) == gate_base);
	assert(sym_base((void *)g_early_dlsym_destroy) == gate_base);
	assert(sym_base((void *)g_early_dlsym_gs) == gate_base);
	assert(sym_base((void *)g_early_dlsym_ge) == gate_base);
	assert(sym_base((void *)g_early_direct_ar) == gate_base);
	assert(sym_base((void *)g_early_direct_destroy) == gate_base);
	assert(sym_base((void *)g_early_direct_gs) == gate_base);
	assert(sym_base((void *)g_early_direct_ge) == gate_base);
	assert(g_early_direct_ar != g_early_dlsym_ar);
	assert(g_early_direct_destroy != g_early_dlsym_destroy);
	assert(g_early_direct_gs != g_early_dlsym_gs);
	assert(g_early_direct_ge != g_early_dlsym_ge);

	/* Round 1: before cmd page is mapped (g_cmd_mu held in fork_prepare). */
	assert((atomic_load(&st->flags) & FLAG_NCCL_SEEN) == 0);
	run_early_cached_fork_round(st, prov_ar, 0, 0);

	/* Warm direct PLT_MODE_GLOBAL cache and explicit dlsym wrappers. */
	assert(g_early_direct_ar(NULL, NULL, 4, 0, 0, NULL, (void *)0x1000) == 0);
	assert(g_early_direct_destroy(NULL) == 11);
	assert(g_early_direct_gs() == 0);
	assert(g_early_direct_ge() == 0);
	assert(g_early_dlsym_ar(NULL, NULL, 4, 0, 0, NULL, (void *)0x2000) == 0);
	assert(g_early_dlsym_destroy(NULL) == 11);
	assert(g_early_dlsym_gs() == 0);
	assert(g_early_dlsym_ge() == 0);
	assert(atomic_load(&st->entered) == 6 && atomic_load(&st->issued) == 6);
	int phdr_before = atomic_load(phdr_calls);
	assert(g_early_direct_ar(NULL, NULL, 4, 0, 0, NULL, (void *)0x1000) == 0);
	assert(g_early_direct_destroy(NULL) == 11);
	assert(g_early_direct_gs() == 0);
	assert(g_early_direct_ge() == 0);
	assert(atomic_load(phdr_calls) == phdr_before);
	assert(atomic_load(&st->entered) == 9 && atomic_load(&st->issued) == 9);

	/* Round 2: warm global cache in MODE_OPEN (g_stream_mu held; extra GroupStart). */
	run_early_cached_fork_round(st, prov_ar, 0, 1);
	assert(g_early_direct_ar(NULL, NULL, 4, 0, 0, NULL, (void *)0x1000) == 0);
	assert(atomic_load(&st->entered) == 10 && atomic_load(&st->issued) == 10);

	/* Round 3: warm global cache in MODE_TARGET at target (g_sync_mu held; no park). */
	write_cmd(MODE_TARGET, 2, 10);
	run_early_cached_fork_round(st, prov_ar, 0, 0);
	write_cmd(MODE_OPEN, 3, 0);

	/* Round 4: inside an open group (extra GroupEnd must not drop TLS group depth). */
	assert(g_early_direct_gs() == 0);
	assert(atomic_load(&st->entered) == 11 && atomic_load(&st->issued) == 10);
	run_early_cached_fork_round(st, prov_ar, 1, 1);
	assert(g_early_direct_ar(NULL, NULL, 4, 0, 0, NULL, (void *)0x1000) == 0);
	assert(atomic_load(&st->entered) == 11 && atomic_load(&st->issued) == 10);
	assert(g_early_direct_ge() == 0);
	assert(atomic_load(&st->entered) == 11 && atomic_load(&st->issued) == 11);
	assert((atomic_load(&st->flags) & FLAG_MULTI_PROVIDER) == 0);

	assert(dlclose(ha) == 0);
	printf("PASS plt_fork_early_atfork_cached_wrappers\n");
}

struct fork_cancel_arg {
	int nforks;
	_Atomic int *inject_enabled;
	_Atomic int *inject_in_walk;
	_Atomic int *inject_forker_go;
	_Atomic int ready;
	_Atomic int cancel_sent;
	_Atomic int forks_done;
	_Atomic int reached_testcancel;
};

static void *fork_cancel_worker(void *raw) {
	struct fork_cancel_arg *a = (struct fork_cancel_arg *)raw;
	assert(pthread_setcanceltype(PTHREAD_CANCEL_DEFERRED, NULL) == 0);
	assert(pthread_setcancelstate(PTHREAD_CANCEL_DISABLE, NULL) == 0);
	atomic_store(&a->ready, 1);
	while (atomic_load(&a->cancel_sent) == 0) {
		sched_yield();
	}
	for (int i = 0; i < a->nforks; i++) {
		if (i == 0) {
			if (a->inject_enabled != NULL) {
				/* Hold one active gate walk past 2 ms so fork_prepare hits both poll and open waits. */
				atomic_store(a->inject_forker_go, 0);
				atomic_store(a->inject_enabled, 1);
				while (atomic_load(a->inject_in_walk) == 0) {
					sched_yield();
				}
				atomic_store(a->inject_forker_go, 1);
			}
		} else {
			usleep(100);
		}
		assert(pthread_setcancelstate(PTHREAD_CANCEL_ENABLE, NULL) == 0);
		pid_t pid = fork();
		if (pid == 0) {
			_exit(0);
		}
		assert(pthread_setcancelstate(PTHREAD_CANCEL_DISABLE, NULL) == 0);
		assert(pid > 0);
		int wstatus = 0;
		assert(waitpid(pid, &wstatus, 0) == pid);
		assert(WIFEXITED(wstatus) && WEXITSTATUS(wstatus) == 0);
		atomic_fetch_add(&a->forks_done, 1);
	}
	atomic_store(&a->reached_testcancel, 1);
	assert(pthread_setcancelstate(PTHREAD_CANCEL_ENABLE, NULL) == 0);
	pthread_testcancel();
	return NULL;
}

static void run_plt_fork_cancel(const char *plugin_a) {
	init_cmd_page();
	signal(SIGALRM, SIG_DFL);
	alarm(20);

	_Atomic int *enabled = (_Atomic int *)dlsym(RTLD_DEFAULT, "phdr_inject_enabled");
	_Atomic int *hits = (_Atomic int *)dlsym(RTLD_DEFAULT, "phdr_inject_hits");
	_Atomic int *in_walk = (_Atomic int *)dlsym(RTLD_DEFAULT, "phdr_inject_in_walk");
	_Atomic int *forker_go = (_Atomic int *)dlsym(RTLD_DEFAULT, "phdr_inject_forker_go");
	assert(enabled != NULL && hits != NULL && in_walk != NULL && forker_go != NULL);

	void *hpa = dlopen(plugin_a, RTLD_LOCAL | RTLD_NOW);
	assert(hpa != NULL);
	destroy_fn pa = (destroy_fn)dlsym(hpa, "plugin_call_destroy");
	assert(pa != NULL && pa(NULL) == 11);

	const int nthreads = 8;
	const int nforks = 200;
	struct fork_stress_ctx ctx = {.fn = pa, .stop = 0, .ready = 0, .calls = 0, .bad = 0};
	pthread_t th[8];
	for (int i = 0; i < nthreads; i++) {
		assert(pthread_create(&th[i], NULL, fork_stress_worker, &ctx) == 0);
	}
	while (atomic_load(&ctx.ready) < nthreads || atomic_load(&ctx.calls) < 100) {
		usleep(200);
	}

	struct fork_cancel_arg arg = {
		.nforks = nforks,
		.inject_enabled = enabled,
		.inject_in_walk = in_walk,
		.inject_forker_go = forker_go,
	};
	pthread_t forker;
	assert(pthread_create(&forker, NULL, fork_cancel_worker, &arg) == 0);
	while (atomic_load(&arg.ready) == 0) {
		sched_yield();
	}
	assert(pthread_cancel(forker) == 0);
	atomic_store(&arg.cancel_sent, 1);

	void *ret = NULL;
	assert(pthread_join(forker, &ret) == 0);
	assert(atomic_load(&arg.forks_done) == nforks);
	assert(atomic_load(&arg.reached_testcancel) == 1);
	assert(ret == PTHREAD_CANCELED);
	assert(atomic_load(hits) == 1);

	/* Confirm g_walk_mu stays unlocked: workers advance and a later fork succeeds. */
	long before = atomic_load(&ctx.calls);
	while (atomic_load(&ctx.calls) < before + 100) {
		usleep(1000);
	}
	pid_t pid = fork();
	assert(pid >= 0);
	if (pid == 0) {
		alarm(3);
		_exit(pa(NULL) == 11 ? 0 : 41);
	}
	int wstatus = 0;
	assert(waitpid(pid, &wstatus, 0) == pid);
	assert(WIFEXITED(wstatus) && WEXITSTATUS(wstatus) == 0);

	atomic_store(&ctx.stop, 1);
	for (int i = 0; i < nthreads; i++) {
		assert(pthread_join(th[i], NULL) == 0);
	}
	alarm(0);
	assert(atomic_load(&ctx.bad) == 0);
	assert(dlclose(hpa) == 0);
	printf("PASS plt_fork_cancel (forks=%d)\n", nforks);
}

static void run_plt_fork_cancel_atfork_mismatch(const char *plugin_a, const char *path_b) {
	init_cmd_page();
	signal(SIGALRM, SIG_DFL);
	alarm(10);
	assert(g_early_atfork_registered == 1 && g_early_atfork_reg_rc == 0);

	void *gate_base = NULL;
	struct gate_status *st = get_status(&gate_base);
	void *hpa = dlopen(plugin_a, RTLD_LOCAL | RTLD_NOW);
	void *hb = dlopen(path_b, RTLD_LOCAL | RTLD_NOW);
	assert(hpa != NULL && hb != NULL);
	destroy_fn pa = (destroy_fn)dlsym(hpa, "plugin_call_destroy");
	assert(pa != NULL && pa(NULL) == 11);
	assert((atomic_load(&st->flags) & FLAG_MULTI_PROVIDER) == 0);

	g_early_atfork_handle = hb;
	atomic_store(&g_early_atfork_armed, 1);

	struct fork_cancel_arg arg = {.nforks = 1};
	pthread_t forker;
	assert(pthread_create(&forker, NULL, fork_cancel_worker, &arg) == 0);
	while (atomic_load(&arg.ready) == 0) {
		sched_yield();
	}
	assert(pthread_cancel(forker) == 0);
	atomic_store(&arg.cancel_sent, 1);

	void *ret = NULL;
	assert(pthread_join(forker, &ret) == 0);
	assert(atomic_load(&arg.forks_done) == 1);
	assert(atomic_load(&arg.reached_testcancel) == 1);
	assert(ret == PTHREAD_CANCELED);
	assert(atomic_load(&g_early_atfork_armed) == 0);
	assert((atomic_load(&st->flags) & FLAG_MULTI_PROVIDER) != 0);

	destroy_fn sym = (destroy_fn)atomic_load(&g_early_atfork_sym);
	assert(sym != NULL && sym_base((void *)sym) != gate_base && sym(NULL) == 22);

	/* Confirm g_walk_mu and the other gate mutexes stay unlocked on another thread. */
	assert(pa(NULL) == 11);
	pid_t pid = fork();
	assert(pid >= 0);
	if (pid == 0) {
		alarm(3);
		_exit((pa(NULL) == 11 && (atomic_load(&st->flags) & FLAG_MULTI_PROVIDER) != 0) ? 0 : 42);
	}
	int wstatus = 0;
	assert(waitpid(pid, &wstatus, 0) == pid);
	assert(WIFEXITED(wstatus) && WEXITSTATUS(wstatus) == 0);
	alarm(0);

	assert(dlclose(hb) == 0);
	assert(dlclose(hpa) == 0);
	printf("PASS plt_fork_cancel_atfork_mismatch\n");
}

static void run_plt_unscoped_warm_then_load_b(const char *path_a, const char *path_b,
					      int global_b, int fail_retain_b, const char *label) {
	init_cmd_page();
	struct gate_status *st = get_status(NULL);
	_Atomic int *allow_hits = NULL;
	_Atomic int *blocked = NULL;
	const char *volatile *substr = NULL;
	if (fail_retain_b) {
		allow_hits = (_Atomic int *)dlsym(RTLD_DEFAULT, "fail_noload_allow_hits");
		blocked = (_Atomic int *)dlsym(RTLD_DEFAULT, "fail_noload_blocked");
		substr = (const char *volatile *)dlsym(RTLD_DEFAULT, "fail_noload_substr");
		assert(allow_hits != NULL && blocked != NULL && substr != NULL);
	}

	void *ha = dlopen(path_a, RTLD_LOCAL | RTLD_NOW);
	assert(ha != NULL);
	destroy_fn plt_d = (destroy_fn)dlsym(RTLD_DEFAULT, "ncclCommDestroy");
	assert(plt_d != NULL);
	assert(plt_d(NULL) == 11);
	assert(plt_d(NULL) == 11);
	assert((atomic_load(&st->flags) & FLAG_MULTI_PROVIDER) == 0);
	assert(atomic_load(&st->entered) == 2 && atomic_load(&st->issued) == 2);

	/* Loading B bumps dlpi_adds without dlclose; the cached unscoped slot must fail closed. */
	void *hb = dlopen(path_b, (global_b ? RTLD_GLOBAL : RTLD_LOCAL) | RTLD_NOW);
	assert(hb != NULL);
	if (fail_retain_b) {
		*substr = path_b;
		atomic_store(blocked, 0);
		atomic_store(allow_hits, 0);
	}
	int rc = plt_d(NULL);
	if (rc != 2) {
		fprintf(stderr, "%s: unexpected rc=%d (want 2)\n", label, rc);
	}
	assert(rc == 2);
	if (fail_retain_b) {
		assert(atomic_load(blocked) == 1);
		atomic_store(allow_hits, -1);
		*substr = NULL;
	}
	assert((atomic_load(&st->flags) & FLAG_MULTI_PROVIDER) != 0);
	assert(atomic_load(&st->entered) == 2 && atomic_load(&st->issued) == 2);

	assert(dlclose(hb) == 0);
	if (fail_retain_b) {
		assert(dlopen(path_b, RTLD_NOLOAD | RTLD_LAZY | RTLD_LOCAL) == NULL);
	}
	assert(dlclose(ha) == 0);
	printf("PASS %s\n", label);
}

static void run_plt_unscoped_warm_then_explicit_b(const char *path_a, const char *custom_b) {
	init_cmd_page();
	void *gate_base = NULL;
	struct gate_status *st = get_status(&gate_base);

	/* Load custom B before warming so dlpi_adds and dlpi_subs stay unchanged on dlsym(hb, ...). */
	void *ha = dlopen(path_a, RTLD_LOCAL | RTLD_NOW);
	void *hb = dlopen(custom_b, RTLD_LOCAL | RTLD_NOW);
	assert(ha != NULL && hb != NULL);
	destroy_fn plt_d = (destroy_fn)dlsym(RTLD_DEFAULT, "ncclCommDestroy");
	assert(plt_d != NULL);
	assert(plt_d(NULL) == 11);
	assert(plt_d(NULL) == 11);
	assert((atomic_load(&st->flags) & FLAG_MULTI_PROVIDER) == 0);
	assert(atomic_load(&st->entered) == 2 && atomic_load(&st->issued) == 2);

	(void)dlerror();
	bcast_new_fn b_bc = (bcast_new_fn)dlsym(hb, "ncclBroadcast");
	assert(b_bc != NULL && dlerror() == NULL && sym_base((void *)b_bc) != gate_base);
	assert((atomic_load(&st->flags) & FLAG_MULTI_PROVIDER) != 0);

	assert(plt_d(NULL) == 2);
	assert(atomic_load(&st->entered) == 2 && atomic_load(&st->issued) == 2);

	assert(dlclose(hb) == 0);
	assert(dlclose(ha) == 0);
	printf("PASS plt_unscoped_warm_then_explicit_b\n");
}

static void run_plt_custom_fallback_saw_match(const char *custom_a, const char *empty_nccl) {
	init_cmd_page();
	void *gate_base = NULL;
	struct gate_status *st = get_status(&gate_base);

	void *ha = dlopen(custom_a, RTLD_LOCAL | RTLD_NOW);
	assert(ha != NULL);
	destroy_fn exp_a = (destroy_fn)dlsym(ha, "ncclCommDestroy");
	assert(exp_a != NULL && sym_base((void *)exp_a) == gate_base);

	destroy_fn plt_d = (destroy_fn)dlsym(RTLD_DEFAULT, "ncclCommDestroy");
	assert(plt_d != NULL && plt_d(NULL) == 11);
	assert(atomic_load(&st->entered) == 1 && atomic_load(&st->issued) == 1);
	assert((atomic_load(&st->flags) & FLAG_MULTI_PROVIDER) == 0);

	/* A loaded libnccl.so match lacking the symbol sets saw_match and blocks custom fallback. */
	void *he = dlopen(empty_nccl, RTLD_LOCAL | RTLD_NOW);
	assert(he != NULL);
	assert(plt_d(NULL) == 2);
	assert((atomic_load(&st->flags) & FLAG_MULTI_PROVIDER) == 0);
	assert(atomic_load(&st->entered) == 1 && atomic_load(&st->issued) == 1);

	assert(dlclose(he) == 0);
	assert(dlclose(ha) == 0);
	printf("PASS plt_custom_fallback_saw_match\n");
}

static void run_plt_custom_fallback_pinned_plt(const char *custom_a, const char *plugin_ca) {
	init_cmd_page();
	void *gate_base = NULL;
	struct gate_status *st = get_status(&gate_base);

	void *ha = dlopen(custom_a, RTLD_LOCAL | RTLD_NOW);
	void *hpa = dlopen(plugin_ca, RTLD_LOCAL | RTLD_NOW);
	assert(ha != NULL && hpa != NULL);
	destroy_fn exp_a = (destroy_fn)dlsym(ha, "ncclCommDestroy");
	destroy_fn pa_d = (destroy_fn)dlsym(hpa, "plugin_call_destroy");
	assert(exp_a != NULL && sym_base((void *)exp_a) == gate_base && pa_d != NULL);

	destroy_fn plt_d = (destroy_fn)dlsym(RTLD_DEFAULT, "ncclCommDestroy");
	assert(plt_d != NULL && plt_d(NULL) == 11);
	assert(atomic_load(&st->entered) == 1 && atomic_load(&st->issued) == 1);

	/* Caller-scoped call pins g_plt_provider_map to custom_a without setting bit 7. */
	assert(pa_d(NULL) == 11);
	assert((atomic_load(&st->flags) & FLAG_MULTI_PROVIDER) == 0);
	assert(atomic_load(&st->entered) == 2 && atomic_load(&st->issued) == 2);

	/* Once g_plt_provider_map is pinned, unscoped custom-named fallback must not run. */
	assert(plt_d(NULL) == 2);
	assert((atomic_load(&st->flags) & FLAG_MULTI_PROVIDER) == 0);
	assert(atomic_load(&st->entered) == 2 && atomic_load(&st->issued) == 2);

	assert(dlclose(hpa) == 0);
	assert(dlclose(ha) == 0);
	printf("PASS plt_custom_fallback_pinned_plt\n");
}

int main(int argc, char **argv) {
	const char *tc = getenv("TEST_CASE");
	assert(tc != NULL);
	if (strcmp(tc, "local_gate") == 0) {
		assert(argc == 3);
		run_local_gate(argv[1], argv[2]);
		return 0;
	}
	if (strcmp(tc, "chain") == 0) {
		assert(argc == 4);
		run_chain(argv[1], argv[2], argv[3]);
		return 0;
	}
	if (strcmp(tc, "reentrant_stub") == 0) {
		assert(argc == 2);
		run_reentrant_stub(argv[1]);
		return 0;
	}
	if (strcmp(tc, "caller_scope") == 0) {
		assert(argc == 3);
		run_caller_scope(argv[1], argv[2]);
		return 0;
	}
	if (strcmp(tc, "stress") == 0) {
		assert(argc == 3);
		run_stress(argv[1], argv[2]);
		return 0;
	}
	if (strcmp(tc, "multi_provider_direct_first") == 0) {
		assert(argc == 5);
		run_multi_provider_direct_first(argv[1], argv[2], argv[3], argv[4]);
		return 0;
	}
	if (strcmp(tc, "multi_provider_explicit_first") == 0) {
		assert(argc == 5);
		run_multi_provider_explicit_first(argv[1], argv[2], argv[3], argv[4]);
		return 0;
	}
	if (strcmp(tc, "multi_provider_two_explicit") == 0) {
		assert(argc == 4);
		run_multi_provider_two_explicit(argv[1], argv[2], argv[3]);
		return 0;
	}
	if (strcmp(tc, "lazy_retain_then_explicit") == 0) {
		assert(argc == 2);
		run_lazy_retain_dlclose(argv[1], 1);
		return 0;
	}
	if (strcmp(tc, "lazy_retain_only") == 0) {
		assert(argc == 2);
		run_lazy_retain_dlclose(argv[1], 0);
		return 0;
	}
	if (strcmp(tc, "retain_failure") == 0) {
		assert(argc == 3);
		run_retain_failure(argv[1], argv[2]);
		return 0;
	}
	if (strcmp(tc, "upstream_preload") == 0) {
		assert(argc == 3);
		run_upstream_preload(argv[1], argv[2]);
		return 0;
	}
	if (strcmp(tc, "plt_explicit_b_plugin_b") == 0) {
		assert(argc == 4);
		run_plt_explicit_then_plugin(argv[1], argv[2], argv[3], 1, 22, 22, 0, "explicit_b_plugin_b");
		return 0;
	}
	if (strcmp(tc, "plt_explicit_a_plugin_b") == 0) {
		assert(argc == 4);
		run_plt_explicit_then_plugin(argv[1], argv[2], argv[3], 0, 11, 22, 1, "explicit_a_plugin_b");
		return 0;
	}
	if (strcmp(tc, "plt_custom_ab") == 0) {
		assert(argc == 4);
		run_plt_explicit_then_plugin(argv[1], argv[2], argv[3], 0, 11, 22, 1, "custom_ab");
		return 0;
	}
	if (strcmp(tc, "plt_custom_alternate") == 0) {
		assert(argc == 5);
		run_plt_warm_alternate(argv[1], argv[2], argv[3], argv[4], "custom_alternate");
		return 0;
	}
	if (strcmp(tc, "plt_transitive") == 0) {
		assert(argc == 5);
		run_plt_transitive(argv[1], argv[2], argv[3], argv[4]);
		return 0;
	}
	if (strcmp(tc, "plt_warm_alternate") == 0) {
		assert(argc == 5);
		run_plt_warm_alternate(argv[1], argv[2], argv[3], argv[4], "warm_alternate");
		return 0;
	}
	if (strcmp(tc, "plt_unload_cycles") == 0) {
		assert(argc == 5);
		run_plt_unload_cycles(argv[1], argv[2], argv[3], argv[4]);
		return 0;
	}
	if (strcmp(tc, "plt_unscoped_main") == 0) {
		assert(argc == 3);
		run_plt_unscoped_ambiguous(argv[1], argv[2], NULL);
		return 0;
	}
	if (strcmp(tc, "plt_unscoped_tailcall") == 0) {
		assert(argc == 4);
		run_plt_unscoped_ambiguous(argv[1], argv[2], argv[3]);
		return 0;
	}
	if (strcmp(tc, "plt_selective_retain_unscoped_open") == 0) {
		assert(argc == 2);
		run_selective_retain_unscoped(argv[1], 0);
		return 0;
	}
	if (strcmp(tc, "plt_selective_retain_unscoped_hold") == 0) {
		assert(argc == 2);
		run_selective_retain_unscoped(argv[1], 1);
		return 0;
	}
	if (strcmp(tc, "plt_selective_retain_scoped") == 0) {
		assert(argc == 3);
		run_selective_retain_scoped(argv[1], argv[2]);
		return 0;
	}
	if (strcmp(tc, "plt_late_global") == 0) {
		assert(argc == 5);
		run_plt_late_global(argv[1], argv[2], argv[3], argv[4]);
		return 0;
	}
	if (strcmp(tc, "plt_early_global") == 0) {
		assert(argc == 4);
		run_plt_early_global(argv[1], argv[2], argv[3]);
		return 0;
	}
	if (strcmp(tc, "plt_promote_local_to_global") == 0) {
		assert(argc == 6);
		run_plt_promote_local_to_global(argv[1], argv[2], argv[3], argv[4], argv[5]);
		return 0;
	}
	if (strcmp(tc, "plt_caller_noload_fail") == 0) {
		assert(argc == 3);
		run_plt_caller_noload_fail(argv[1], argv[2]);
		return 0;
	}
	if (strcmp(tc, "plt_caller_noload_fail_scoped") == 0) {
		assert(argc == 4);
		run_plt_caller_noload_fail_scoped(argv[1], argv[2], argv[3]);
		return 0;
	}
	if (strcmp(tc, "plt_soname_alias_single") == 0) {
		assert(argc == 2);
		run_plt_soname_alias(argv[1], NULL);
		return 0;
	}
	if (strcmp(tc, "plt_soname_alias_double") == 0) {
		assert(argc == 3);
		run_plt_soname_alias(argv[1], argv[2]);
		return 0;
	}
	if (strcmp(tc, "plt_phdr_inject") == 0) {
		assert(argc == 5);
		run_plt_phdr_inject(argv[1], atoi(argv[2]), atoi(argv[3]), argv[4]);
		return 0;
	}
	if (strcmp(tc, "plt_min_stack_thread") == 0) {
		assert(argc == 3);
		run_plt_min_stack_thread(argv[1], argv[2]);
		return 0;
	}
	if (strcmp(tc, "plt_fork_concurrent_dlopen") == 0) {
		assert(argc == 3);
		run_plt_fork_concurrent_dlopen(argv[1], argv[2]);
		return 0;
	}
	if (strcmp(tc, "plt_fork_early_atfork_dlsym") == 0) {
		assert(argc == 3);
		run_plt_fork_early_atfork_dlsym(argv[1], argv[2], 0, "plt_fork_early_atfork_dlsym");
		return 0;
	}
	if (strcmp(tc, "plt_fork_early_atfork_foreign_phdr") == 0) {
		assert(argc == 3);
		run_plt_fork_early_atfork_dlsym(argv[1], argv[2], 1, "plt_fork_early_atfork_foreign_phdr");
		return 0;
	}
	if (strcmp(tc, "plt_fork_early_atfork_cached_wrappers") == 0) {
		assert(argc == 2);
		run_plt_fork_early_atfork_cached_wrappers(argv[1]);
		return 0;
	}
	if (strcmp(tc, "plt_fork_cancel") == 0) {
		assert(argc == 2);
		run_plt_fork_cancel(argv[1]);
		return 0;
	}
	if (strcmp(tc, "plt_fork_cancel_atfork_mismatch") == 0) {
		assert(argc == 3);
		run_plt_fork_cancel_atfork_mismatch(argv[1], argv[2]);
		return 0;
	}
	if (strcmp(tc, "plt_unscoped_warm_then_load_b") == 0) {
		assert(argc == 3);
		run_plt_unscoped_warm_then_load_b(argv[1], argv[2], 0, 0, "plt_unscoped_warm_then_load_b");
		return 0;
	}
	if (strcmp(tc, "plt_unscoped_warm_then_global_b") == 0) {
		assert(argc == 3);
		run_plt_unscoped_warm_then_load_b(argv[1], argv[2], 1, 0, "plt_unscoped_warm_then_global_b");
		return 0;
	}
	if (strcmp(tc, "plt_unscoped_warm_then_global_b_retain_fail") == 0) {
		assert(argc == 3);
		run_plt_unscoped_warm_then_load_b(argv[1], argv[2], 1, 1, "plt_unscoped_warm_then_global_b_retain_fail");
		return 0;
	}
	if (strcmp(tc, "plt_unscoped_warm_then_explicit_b") == 0) {
		assert(argc == 3);
		run_plt_unscoped_warm_then_explicit_b(argv[1], argv[2]);
		return 0;
	}
	if (strcmp(tc, "plt_custom_fallback_saw_match") == 0) {
		assert(argc == 3);
		run_plt_custom_fallback_saw_match(argv[1], argv[2]);
		return 0;
	}
	if (strcmp(tc, "plt_custom_fallback_pinned_plt") == 0) {
		assert(argc == 3);
		run_plt_custom_fallback_pinned_plt(argv[1], argv[2]);
		return 0;
	}
	fprintf(stderr, "unknown TEST_CASE: %s\n", tc);
	return 2;
}
