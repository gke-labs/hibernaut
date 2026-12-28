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

#include <assert.h>
#include <dlfcn.h>
#include <fcntl.h>
#include <limits.h>
#include <linux/futex.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#define CMD_MAGIC 0x474e4748u
#define CMD_VER 1u
#define STATUS_MAGIC 0x53474e48u
#define STATUS_VER 1u
#define MODE_OPEN 0u
#define MODE_HOLD 1u
#define MODE_TARGET 2u
#define FLAG_NCCL_SEEN (1u << 0)
#define FLAG_CONCURRENT (1u << 1)
#define FLAG_SYNC_UNAVAIL (1u << 2)
#define FLAG_SYNC_TIMEOUT (1u << 3)
#define FLAG_CMD_UNMAPPED (1u << 4)
#define FLAG_DEFAULT_STREAM (1u << 5)

struct gate_cmd {
	uint32_t magic;
	uint32_t version;
	_Atomic uint32_t seq;
	_Atomic uint32_t mode;
	_Atomic uint64_t gen;
	_Atomic uint64_t target;
	_Atomic uint64_t flags;
};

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

typedef struct { char internal[128]; } ncclUniqueId;
extern int ncclAllReduce(const void *, void *, size_t, int, int, void *, void *);
extern int ncclBcast(void *, size_t, int, int, void *, void *);
extern int ncclGroupStart(void);
extern int ncclGroupEnd(void);
extern int ncclCommInitRank(void **, int, ncclUniqueId, int);
extern int ncclCommSplit(void *, int, int, void **, void *);
extern int ncclCommDestroy(void *);

extern _Atomic int fake_events_created;
extern _Atomic int fake_events_destroyed;
extern _Atomic int fake_event_polls_before_ready;
extern _Atomic int fake_stream_sync_calls;
extern _Atomic int fake_nccl_delay_ms;
extern _Atomic int fake_nccl_reentrant;
extern _Atomic int fake_nccl_group_start_fail;
extern _Atomic int fake_fail_record_default;
extern _Atomic(void *) fake_fail_record_stream;
extern _Atomic int fake_fail_record_rc;
#ifdef WITH_DRIVER_QUERY
extern _Atomic int fake_drv_query_calls;
extern _Atomic int fake_drv_polls_before_ready;
#endif

static int g_cmd_fd = -1;
static void *g_wake_map = NULL;
static uint32_t g_seq = 2;

static void write_cmd(uint32_t mode, uint64_t gen, uint64_t target) {
	uint32_t odd = g_seq + 1;
	uint32_t even = g_seq + 2;
	assert(pwrite(g_cmd_fd, &odd, sizeof(odd), 8) == sizeof(odd));
	assert(pwrite(g_cmd_fd, &mode, sizeof(mode), 12) == sizeof(mode));
	assert(pwrite(g_cmd_fd, &gen, sizeof(gen), 16) == sizeof(gen));
	assert(pwrite(g_cmd_fd, &target, sizeof(target), 24) == sizeof(target));
	uint64_t flags = 0;
	assert(pwrite(g_cmd_fd, &flags, sizeof(flags), 32) == sizeof(flags));
	assert(pwrite(g_cmd_fd, &even, sizeof(even), 8) == sizeof(even));
	g_seq = even;
	syscall(SYS_futex, (uint32_t *)((char *)g_wake_map + 8), FUTEX_WAKE, INT_MAX, NULL, NULL, 0);
}

static void *worker_two_collectives(void *arg) {
	(void)arg;
	void *s1 = (void *)0x1000;
	assert(ncclAllReduce(NULL, NULL, 4, 0, 0, NULL, s1) == 0);
	assert(ncclAllReduce(NULL, NULL, 4, 0, 0, NULL, NULL) == 0); /* default stream 0 */
	return NULL;
}

static void *worker_single_slow(void *arg) {
	(void)arg;
	assert(ncclAllReduce(NULL, NULL, 4, 0, 0, NULL, (void *)0x2000) == 0);
	return NULL;
}

static void wait_until_u64(_Atomic uint64_t *p, uint64_t want) {
	for (int i = 0; i < 400; i++) {
		if (atomic_load(p) == want) return;
		usleep(5000);
	}
	fprintf(stderr, "timeout waiting for u64=%llu (got %llu)\n",
		(unsigned long long)want, (unsigned long long)atomic_load(p));
	abort();
}

static void wait_until_u32(_Atomic uint32_t *p, uint32_t want) {
	for (int i = 0; i < 400; i++) {
		if (atomic_load(p) == want) return;
		usleep(5000);
	}
	fprintf(stderr, "timeout waiting for u32=%u (got %u)\n", want, atomic_load(p));
	abort();
}

int main(void) {
	const char *mode = getenv("TEST_CASE");
	if (mode == NULL) mode = "main";
	struct gate_status *st = (struct gate_status *)dlsym(RTLD_DEFAULT, "hibernaut_gate_status");
	assert(st != NULL);
	assert(st->magic == STATUS_MAGIC);
	assert(st->version == STATUS_VER);

	if (strcmp(mode, "unmapped") == 0) {
		assert(ncclAllReduce(NULL, NULL, 4, 0, 0, NULL, NULL) == 0);
		assert((atomic_load(&st->flags) & FLAG_CMD_UNMAPPED) != 0);
		printf("PASS unmapped\n");
		return 0;
	}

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
	assert(pwrite(g_cmd_fd, page, sizeof(page), 0) == sizeof(page));
	/* Shared PROT_READ mapping matching agent contract. */
	g_wake_map = mmap(NULL, 4096, PROT_READ, MAP_SHARED, g_cmd_fd, 0);
	assert(g_wake_map != MAP_FAILED);

	if (strcmp(mode, "fallback_stream_sync") == 0) {
		assert(ncclAllReduce(NULL, NULL, 4, 0, 0, NULL, NULL) == 0);
		write_cmd(MODE_TARGET, 2, 1);
		pthread_t th;
		pthread_create(&th, NULL, worker_single_slow, NULL);
		wait_until_u32(&st->waiting, 1);
		wait_until_u64(&st->synced_at, 1);
		assert(atomic_load(&fake_stream_sync_calls) == 1);
		write_cmd(MODE_OPEN, 2, 0);
		pthread_join(th, NULL);
		printf("PASS fallback_stream_sync\n");
		return 0;
	}

#ifdef WITH_DRIVER_QUERY
	if (strcmp(mode, "driver_query_fallback") == 0) {
		atomic_store(&fake_drv_polls_before_ready, 2);
		assert(ncclAllReduce(NULL, NULL, 4, 0, 0, NULL, (void *)0x1000) == 0);
		write_cmd(MODE_TARGET, 2, 1);
		pthread_t th;
		pthread_create(&th, NULL, worker_single_slow, NULL);
		wait_until_u32(&st->waiting, 1);
		wait_until_u64(&st->synced_at, 1);
		assert(atomic_load(&fake_drv_query_calls) >= 3);
		assert(atomic_load(&fake_stream_sync_calls) == 0);
		write_cmd(MODE_OPEN, 2, 0);
		pthread_join(th, NULL);
		printf("PASS driver_query_fallback\n");
		return 0;
	}
#endif

	if (strcmp(mode, "drop_dead_stream") == 0) {
		void *dead_s = (void *)0xdead;
		void *live_s = (void *)0x1000;
		assert(ncclAllReduce(NULL, NULL, 4, 0, 0, NULL, dead_s) == 0);
		assert(ncclAllReduce(NULL, NULL, 4, 0, 0, NULL, live_s) == 0);
		assert(atomic_load(&st->stream_count) == 2);
		atomic_store(&fake_fail_record_stream, dead_s);
		write_cmd(MODE_TARGET, 2, 2);
		pthread_t th;
		pthread_create(&th, NULL, worker_single_slow, NULL);
		wait_until_u32(&st->waiting, 1);
		wait_until_u64(&st->synced_at, 2);
		assert((atomic_load(&st->flags) & FLAG_SYNC_UNAVAIL) == 0);
		assert(atomic_load(&st->stream_count) == 1);
		assert(atomic_load(&fake_events_created) == atomic_load(&fake_events_destroyed));
		write_cmd(MODE_OPEN, 2, 0);
		pthread_join(th, NULL);
		/* Default stream failure must still fail closed. */
		assert(ncclAllReduce(NULL, NULL, 4, 0, 0, NULL, NULL) == 0);
		atomic_store(&fake_fail_record_default, 1);
		write_cmd(MODE_TARGET, 3, 4);
		pthread_create(&th, NULL, worker_single_slow, NULL);
		wait_until_u32(&st->waiting, 1);
		for (int i = 0; i < 400; i++) {
			if ((atomic_load(&st->flags) & FLAG_SYNC_UNAVAIL) != 0) break;
			usleep(5000);
		}
		assert((atomic_load(&st->flags) & FLAG_SYNC_UNAVAIL) != 0);
		write_cmd(MODE_OPEN, 3, 0);
		pthread_join(th, NULL);
		printf("PASS drop_dead_stream\n");
		return 0;
	}

	if (strcmp(mode, "ev_record_error") == 0) {
		void *err_s = (void *)0x3000;
		void *live_s = (void *)0x1000;
		assert(ncclAllReduce(NULL, NULL, 4, 0, 0, NULL, err_s) == 0);
		assert(ncclAllReduce(NULL, NULL, 4, 0, 0, NULL, live_s) == 0);
		assert(atomic_load(&st->stream_count) == 2);
		/* Non-400 error (e.g. launch failure 719) must fail closed and keep the stream tracked. */
		atomic_store(&fake_fail_record_rc, 719);
		atomic_store(&fake_fail_record_stream, err_s);
		write_cmd(MODE_TARGET, 2, 2);
		pthread_t th;
		pthread_create(&th, NULL, worker_single_slow, NULL);
		wait_until_u32(&st->waiting, 1);
		for (int i = 0; i < 400; i++) {
			if ((atomic_load(&st->flags) & FLAG_SYNC_UNAVAIL) != 0) break;
			usleep(5000);
		}
		assert((atomic_load(&st->flags) & FLAG_SYNC_UNAVAIL) != 0);
		assert(atomic_load(&st->synced_at) == 0);
		assert(atomic_load(&st->stream_count) == 2);
		assert(atomic_load(&fake_events_created) == atomic_load(&fake_events_destroyed));
		write_cmd(MODE_OPEN, 2, 0);
		pthread_join(th, NULL);
		printf("PASS ev_record_error\n");
		return 0;
	}

	if (strcmp(mode, "stream_overflow_sticky") == 0) {
		for (uintptr_t i = 1; i <= 257; i++) {
			assert(ncclAllReduce(NULL, NULL, 4, 0, 0, NULL, (void *)(0x10000u + i * 16u)) == 0);
		}
		assert(atomic_load(&st->stream_count) == 256);
		assert((atomic_load(&st->flags) & FLAG_SYNC_UNAVAIL) != 0);
		/* Entering in MODE_OPEN must not clear overflow-induced FLAG_SYNC_UNAVAIL. */
		assert(ncclAllReduce(NULL, NULL, 4, 0, 0, NULL, (void *)0x10010u) == 0);
		assert((atomic_load(&st->flags) & FLAG_SYNC_UNAVAIL) != 0);
		/* Transitioning to a new gen and MODE_TARGET must keep FLAG_SYNC_UNAVAIL and refuse synced_at. */
		write_cmd(MODE_TARGET, 2, 258);
		pthread_t th;
		pthread_create(&th, NULL, worker_single_slow, NULL);
		wait_until_u32(&st->waiting, 1);
		usleep(20000);
		assert((atomic_load(&st->flags) & FLAG_SYNC_UNAVAIL) != 0);
		assert(atomic_load(&st->synced_at) == 0);
		assert(atomic_load(&fake_events_created) == 0);
		write_cmd(MODE_OPEN, 3, 0);
		pthread_join(th, NULL);
		assert((atomic_load(&st->flags) & FLAG_SYNC_UNAVAIL) != 0);
		/* Fork child resets sticky stream overflow and can sync cleanly. */
		pid_t child = fork();
		assert(child >= 0);
		if (child == 0) {
			assert((atomic_load(&st->flags) & FLAG_SYNC_UNAVAIL) == 0);
			assert(atomic_load(&st->stream_count) == 0);
			assert(ncclAllReduce(NULL, NULL, 4, 0, 0, NULL, (void *)0x1000) == 0);
			write_cmd(MODE_TARGET, 4, 1);
			pthread_t cth;
			pthread_create(&cth, NULL, worker_single_slow, NULL);
			wait_until_u32(&st->waiting, 1);
			wait_until_u64(&st->synced_at, 1);
			assert((atomic_load(&st->flags) & FLAG_SYNC_UNAVAIL) == 0);
			write_cmd(MODE_OPEN, 4, 0);
			pthread_join(cth, NULL);
			_exit(0);
		}
		int wstatus = 0;
		assert(waitpid(child, &wstatus, 0) == child && WIFEXITED(wstatus) && WEXITSTATUS(wstatus) == 0);
		printf("PASS stream_overflow_sticky\n");
		return 0;
	}

	if (strcmp(mode, "odd_seq_futex") == 0) {
		uint32_t odd = 3;
		assert(pwrite(g_cmd_fd, &odd, sizeof(odd), 8) == sizeof(odd));
		pthread_t th;
		pthread_create(&th, NULL, worker_single_slow, NULL);
		usleep(80000);
		assert(atomic_load(&st->entered) == 0);
		g_seq = 2;
		write_cmd(MODE_OPEN, 1, 0);
		pthread_join(th, NULL);
		assert(atomic_load(&st->entered) == 1);
		printf("PASS odd_seq_futex\n");
		return 0;
	}

	if (strcmp(mode, "sync_timeout") == 0) {
		atomic_store(&fake_event_polls_before_ready, 1000000);
		assert(ncclAllReduce(NULL, NULL, 4, 0, 0, NULL, (void *)0x1000) == 0);
		write_cmd(MODE_TARGET, 2, 1);
		pthread_t th;
		pthread_create(&th, NULL, worker_single_slow, NULL);
		for (int i = 0; i < 400; i++) {
			if ((atomic_load(&st->flags) & FLAG_SYNC_TIMEOUT) != 0) break;
			usleep(5000);
		}
		assert((atomic_load(&st->flags) & FLAG_SYNC_TIMEOUT) != 0);
		assert(atomic_load(&st->synced_at) == 0);
		assert(atomic_load(&fake_events_created) == atomic_load(&fake_events_destroyed));
		write_cmd(MODE_OPEN, 2, 0);
		pthread_join(th, NULL);
		/* MODE_OPEN clears stale FLAG_SYNC_TIMEOUT immediately before the next cut target. */
		assert((atomic_load(&st->flags) & FLAG_SYNC_TIMEOUT) == 0);
		/* Direct gen change (without passing through MODE_OPEN) also clears stale FLAG_SYNC_TIMEOUT before reaching target. */
		write_cmd(MODE_TARGET, 3, 2);
		pthread_create(&th, NULL, worker_single_slow, NULL);
		for (int i = 0; i < 400; i++) {
			if ((atomic_load(&st->flags) & FLAG_SYNC_TIMEOUT) != 0) break;
			usleep(5000);
		}
		assert((atomic_load(&st->flags) & FLAG_SYNC_TIMEOUT) != 0);
		atomic_store(&fake_event_polls_before_ready, 1);
		write_cmd(MODE_TARGET, 4, 5);
		pthread_join(th, NULL);
		assert((atomic_load(&st->flags) & FLAG_SYNC_TIMEOUT) == 0);
		/* Subsequent (gen, target) syncs cleanly. */
		write_cmd(MODE_TARGET, 4, 3);
		pthread_create(&th, NULL, worker_single_slow, NULL);
		wait_until_u32(&st->waiting, 1);
		wait_until_u64(&st->synced_at, 3);
		assert((atomic_load(&st->flags) & FLAG_SYNC_TIMEOUT) == 0);
		write_cmd(MODE_OPEN, 4, 0);
		pthread_join(th, NULL);
		printf("PASS sync_timeout\n");
		return 0;
	}

	if (strcmp(mode, "reentrant") == 0) {
		void *comm = NULL;
		ncclUniqueId uid;
		memset(&uid, 0, sizeof(uid));
		atomic_store(&fake_nccl_reentrant, 1);
		assert(ncclCommInitRank(&comm, 2, uid, 0) == 0);
		assert(ncclBcast(NULL, 4, 0, 0, comm, (void *)0x1000) == 0);
		assert(ncclGroupStart() == 0);
		assert(ncclCommInitRank(&comm, 2, uid, 0) == 0);
		assert(ncclGroupEnd() == 0);
		atomic_store(&fake_nccl_reentrant, 2);
		assert(ncclGroupStart() == 0);
		assert(ncclGroupEnd() == 0);
		atomic_store(&fake_nccl_reentrant, 0);
		atomic_store(&fake_nccl_group_start_fail, 1);
		assert(ncclGroupStart() == 2);
		atomic_store(&fake_nccl_group_start_fail, 0);
		/* Asymmetric internal ncclGroupStart inside a wrapped call must not leak tls_group_depth. */
		atomic_store(&fake_nccl_reentrant, 3);
		assert(ncclCommInitRank(&comm, 2, uid, 0) == 0);
		atomic_store(&fake_nccl_reentrant, 0);
		assert(ncclAllReduce(NULL, NULL, 4, 0, 0, comm, (void *)0x1000) == 0);
		assert(atomic_load(&st->entered) == 7 && atomic_load(&st->issued) == 7);
		assert((atomic_load(&st->flags) & FLAG_NCCL_SEEN) != 0);
		assert((atomic_load(&st->flags) & FLAG_CONCURRENT) == 0);
		printf("PASS reentrant\n");
		return 0;
	}

	if (strcmp(mode, "concurrent") == 0) {
		atomic_store(&fake_nccl_delay_ms, 80);
		pthread_t t1, t2;
		pthread_create(&t1, NULL, worker_single_slow, NULL);
		pthread_create(&t2, NULL, worker_single_slow, NULL);
		pthread_join(t1, NULL);
		pthread_join(t2, NULL);
		assert((atomic_load(&st->flags) & FLAG_CONCURRENT) != 0);
		printf("PASS concurrent\n");
		return 0;
	}

	/* Main scenario: comm lifecycle, nested groups, hold, target, event drain + stream 0, fork reset. */
	void *comm = NULL, *comm2 = NULL;
	ncclUniqueId uid;
	memset(&uid, 0, sizeof(uid));
	assert(ncclCommInitRank(&comm, 2, uid, 0) == 0);
	assert(ncclCommSplit(comm, 0, 0, &comm2, NULL) == 0);
	assert(ncclGroupStart() == 0);
	assert(ncclGroupStart() == 0);
	assert(ncclAllReduce(NULL, NULL, 4, 0, 0, comm, (void *)0x1000) == 0);
	assert(ncclGroupEnd() == 0);
	assert(ncclGroupEnd() == 0);
	assert(ncclCommDestroy(comm2) == 0);
	assert(atomic_load(&st->entered) == 4 && atomic_load(&st->issued) == 4);
	assert((atomic_load(&st->flags) & FLAG_NCCL_SEEN) != 0);

	/* Hold stops next launch before entry. */
	write_cmd(MODE_HOLD, 2, 0);
	pthread_t th;
	pthread_create(&th, NULL, worker_two_collectives, NULL);
	wait_until_u32(&st->waiting, 1);
	assert(atomic_load(&st->entered) == 4 && atomic_load(&st->issued) == 4);

	/* Target 5 admits exactly one collective (no overshoot), drains stream 0x1000 via events, destroys all events. */
	atomic_store(&fake_event_polls_before_ready, 3);
	write_cmd(MODE_TARGET, 2, 5);
	wait_until_u64(&st->entered, 5);
	wait_until_u64(&st->issued, 5);
	wait_until_u64(&st->synced_at, 5);
	assert(atomic_load(&fake_events_created) > 0);
	assert(atomic_load(&fake_events_created) == atomic_load(&fake_events_destroyed));

	/* Open releases second collective (which uses default stream 0). */
	write_cmd(MODE_OPEN, 2, 0);
	pthread_join(th, NULL);
	assert(atomic_load(&st->entered) == 6 && atomic_load(&st->issued) == 6);
	assert((atomic_load(&st->flags) & FLAG_DEFAULT_STREAM) != 0);
	assert(atomic_load(&st->stream_count) == 2);

	/* Fork resets child counters and tracked stream count. */
	pid_t child = fork();
	assert(child >= 0);
	if (child == 0) {
		assert(atomic_load(&st->entered) == 0);
		assert(atomic_load(&st->issued) == 0);
		assert(atomic_load(&st->stream_count) == 0);
		assert(atomic_load(&st->pid) == (uint32_t)getpid());
		_exit(0);
	}
	int wstatus = 0;
	assert(waitpid(child, &wstatus, 0) == child && WIFEXITED(wstatus) && WEXITSTATUS(wstatus) == 0);

	printf("PASS main\n");
	return 0;
}
