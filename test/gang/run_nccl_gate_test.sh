#!/usr/bin/env bash
# Copyright 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT

cat > "$TMP/fake_nccl.c" <<'EOF'
#include <stdatomic.h>
#include <stddef.h>
#include <unistd.h>
typedef struct { char internal[128]; } ncclUniqueId;
_Atomic int fake_nccl_delay_ms = 0;
_Atomic int fake_nccl_reentrant = 0;
_Atomic int fake_nccl_group_start_fail = 0;
static void maybe_delay(void) {
	int ms = atomic_load(&fake_nccl_delay_ms);
	if (ms > 0) usleep((useconds_t)ms * 1000u);
}
int ncclAllReduce(const void *s, void *r, size_t c, int d, int o, void *cm, void *st) {
	(void)s; (void)r; (void)c; (void)d; (void)o; (void)cm; (void)st;
	maybe_delay();
	return 0;
}
int ncclBroadcast(const void *s, void *r, size_t c, int d, int root, void *cm, void *st) {
	(void)s; (void)r; (void)c; (void)d; (void)root; (void)cm; (void)st;
	return 0;
}
int ncclBcast(void *b, size_t c, int d, int root, void *cm, void *st) {
	if (atomic_load(&fake_nccl_reentrant) != 0) {
		return ncclBroadcast(b, b, c, d, root, cm, st);
	}
	(void)b; (void)c; (void)d; (void)root; (void)cm; (void)st;
	return 0;
}
int ncclGroupEnd(void) { return 0; }
int ncclGroupStart(void) {
	if (atomic_load(&fake_nccl_group_start_fail) != 0) {
		return 2;
	}
	if (atomic_exchange(&fake_nccl_reentrant, 0) == 2) {
		int rc = ncclGroupStart();
		if (rc == 0) rc = ncclGroupEnd();
		atomic_store(&fake_nccl_reentrant, 2);
		return rc;
	}
	return 0;
}
int ncclCommInitRankConfig(void **c, int n, ncclUniqueId u, int r, void *cfg) {
	(void)n; (void)u; (void)r; (void)cfg;
	if (atomic_load(&fake_nccl_reentrant) != 0) {
		int rc = ncclGroupStart();
		if (rc != 0) return rc;
		rc = ncclAllReduce(NULL, NULL, 4, 0, 0, NULL, (void *)0x1000);
		int rc2 = ncclGroupEnd();
		if (rc != 0) return rc;
		if (rc2 != 0) return rc2;
	}
	*c = (void *)0x1;
	return 0;
}
int ncclCommInitRank(void **c, int n, ncclUniqueId u, int r) {
	int mode = atomic_load(&fake_nccl_reentrant);
	if (mode == 3) {
		(void)ncclGroupStart();
		*c = (void *)0x1;
		return 0;
	}
	if (mode != 0) {
		return ncclCommInitRankConfig(c, n, u, r, NULL);
	}
	(void)n; (void)u; (void)r; *c = (void *)0x1; return 0;
}
int ncclCommSplit(void *c, int col, int k, void **nc, void *cfg) { (void)c; (void)col; (void)k; (void)cfg; *nc = (void *)0x2; return 0; }
int ncclCommDestroy(void *c) { (void)c; return 0; }
EOF

cat > "$TMP/fake_cudart.c" <<'EOF'
#include <stdatomic.h>
#include <stdlib.h>
_Atomic int fake_events_created = 0;
_Atomic int fake_events_destroyed = 0;
_Atomic int fake_event_polls_before_ready = 0;
_Atomic int fake_stream_sync_calls = 0;
_Atomic int fake_fail_record_default = 0;
_Atomic(void *) fake_fail_record_stream = NULL;
_Atomic int fake_fail_record_rc = 400;
#ifndef NO_EVENTS
int cudaEventCreateWithFlags(void **ev, unsigned int flags) {
	(void)flags;
	_Atomic int *cnt = malloc(sizeof(_Atomic int));
	atomic_init(cnt, atomic_load(&fake_event_polls_before_ready));
	*ev = cnt;
	atomic_fetch_add(&fake_events_created, 1);
	return 0;
}
int cudaEventRecord(void *ev, void *stream) {
	(void)ev;
	if (stream == NULL && atomic_load(&fake_fail_record_default) != 0) return 400;
	if (stream != NULL && stream == atomic_load(&fake_fail_record_stream)) return atomic_load(&fake_fail_record_rc);
	return 0;
}
int cudaEventQuery(void *ev) {
	_Atomic int *cnt = ev;
	int v = atomic_fetch_sub(cnt, 1);
	return v > 0 ? 600 : 0;
}
int cudaEventDestroy(void *ev) {
	free(ev);
	atomic_fetch_add(&fake_events_destroyed, 1);
	return 0;
}
#endif
int cudaStreamSynchronize(void *stream) {
	(void)stream;
	atomic_fetch_add(&fake_stream_sync_calls, 1);
	return 0;
}
EOF

GATE_SRC="$ROOT/third_party/ai-dynamo-snapshot/agent/cmd/nccl-gate/libhibernaut_nccl_gate.c"
python3 -B - "$GATE_SRC" <<'PY'
import pathlib, re, sys

allowed = {
    "dlfcn.h", "errno.h", "fcntl.h", "link.h", "linux/futex.h",
    "pthread.h", "sched.h", "stdatomic.h", "stdbool.h", "stddef.h",
    "stdint.h", "stdlib.h", "string.h", "sys/mman.h", "sys/stat.h",
    "sys/syscall.h", "time.h", "unistd.h",
}
src = pathlib.Path(sys.argv[1]).read_text(encoding="utf-8")
found = []
for lineno, line in enumerate(src.splitlines(), 1):
    m = re.match(r'^\s*#\s*include(?:_next)?\s*(.+?)\s*$', line)
    if not m:
        continue
    target = m.group(1)
    if not (target.startswith("<") and target.endswith(">")):
        sys.exit(f"{sys.argv[1]}:{lineno}: disallowed non-system include {target}")
    hdr = target[1:-1]
    if hdr not in allowed:
        sys.exit(f"{sys.argv[1]}:{lineno}: include <{hdr}> not in POSIX/Linux allowlist")
    found.append(hdr)
if not found:
    sys.exit(f"{sys.argv[1]}: expected at least one #include directive")
PY

CC="${CC:-gcc}"
read -r -a EXTRA_GATE_CFLAGS_ARR <<< "${EXTRA_GATE_CFLAGS:-}"
"$CC" -std=gnu11 -O2 -D_FORTIFY_SOURCE=3 -Wall -Wextra -Werror -fPIC -fvisibility=hidden -shared -Wl,-Bsymbolic-functions \
  "${EXTRA_GATE_CFLAGS_ARR[@]}" \
  "$GATE_SRC" \
  -o "$TMP/libhibernaut_nccl_gate.so" -ldl -lpthread
sh "$ROOT/third_party/ai-dynamo-snapshot/agent/cmd/cuinterpose/check-glibc.sh" "$TMP/libhibernaut_nccl_gate.so"
sh "$ROOT/third_party/ai-dynamo-snapshot/agent/cmd/cuinterpose/check-local-binding.sh" "$TMP/libhibernaut_nccl_gate.so"
dlsym_dis="$(objdump -d --disassemble=dlsym "$TMP/libhibernaut_nccl_gate.so")"
case "$(uname -m)" in
  x86_64)
    if printf '%s\n' "$dlsym_dis" | grep -qE '[[:space:]]callq?[[:space:]]+\*' || \
       ! printf '%s\n' "$dlsym_dis" | grep -qE '[[:space:]]jmpq?[[:space:]]+\*'; then
      echo "ERROR: libhibernaut_nccl_gate.so dlsym did not tail-call glibc dlsym:" >&2
      printf '%s\n' "$dlsym_dis" >&2
      exit 1
    fi
    ;;
  aarch64)
    if printf '%s\n' "$dlsym_dis" | grep -qE '[[:space:]]blr[[:space:]]' || \
       ! printf '%s\n' "$dlsym_dis" | grep -qE '[[:space:]]br[[:space:]]'; then
      echo "ERROR: libhibernaut_nccl_gate.so dlsym did not tail-call glibc dlsym:" >&2
      printf '%s\n' "$dlsym_dis" >&2
      exit 1
    fi
    ;;
  *)
    echo "unsupported arch: $(uname -m)" >&2
    exit 1
    ;;
esac
python3 -B - "$TMP/libhibernaut_nccl_gate.so" <<'PY'
import re, subprocess, sys

dis = subprocess.check_output(["objdump", "-d", sys.argv[1]], text=True)
cur = ""
bad = []
for line in dis.splitlines():
    m = re.match(r"^[0-9a-f]+\s+<([^>]+)>:$", line)
    if m:
        cur = m.group(1)
        if re.fullmatch(r"write(?:@[^@]+)?@plt", cur):
            bad.append(f"{cur}: {line.strip()}")
        continue
    base = cur.split(".", 1)[0]
    if re.search(r"<write(?:@[^@>]+)?@plt(?:\+[^>]*)?>", line):
        bad.append(f"{cur}: {line.strip()}")
    elif re.search(r"<nanosleep(?:@[^@>]+)?@plt(?:\+[^>]*)?>", line) and base != "sync_tracked_streams":
        bad.append(f"{cur}: {line.strip()}")
if bad:
    sys.exit(
        "ERROR: forbidden cancellation-point PLT entry/call "
        "(want 0 write@plt, nanosleep@plt only in sync_tracked_streams):\n"
        + "\n".join(bad)
    )
PY
export_list="$(nm -D --defined-only --format=posix "$TMP/libhibernaut_nccl_gate.so" | awk '{ print $1 }')"
export_count="$(printf '%s\n' "$export_list" | grep -c .)"
if [ "$export_count" -ne 18 ]; then
  echo "ERROR: expected exactly 18 exported symbols in libhibernaut_nccl_gate.so, got $export_count:" >&2
  printf '%s\n' "$export_list" >&2
  exit 1
fi
needed_out="$(readelf -d "$TMP/libhibernaut_nccl_gate.so" | grep '(NEEDED)' || true)"
if printf '%s\n' "$needed_out" | grep -qiE 'cuda|nccl|nvidia|nvml'; then
  echo "ERROR: libhibernaut_nccl_gate.so has forbidden DT_NEEDED entry:" >&2
  printf '%s\n' "$needed_out" >&2
  exit 1
fi
bad_needed="$(printf '%s\n' "$needed_out" | sed -n 's/.*\[\(.*\)\].*/\1/p' | grep -vE '^(libc\.so\.6|ld-linux-[^/]+\.so\.[0-9]+)$' || true)"
if [ -n "$bad_needed" ]; then
  echo "ERROR: libhibernaut_nccl_gate.so has unexpected DT_NEEDED entry:" >&2
  printf '%s\n' "$bad_needed" >&2
  exit 1
fi

"$CC" -std=gnu11 -O2 -D_FORTIFY_SOURCE=3 -Wall -Wextra -Werror -fPIC -fvisibility=hidden \
  "${EXTRA_GATE_CFLAGS_ARR[@]}" -fstack-usage -c "$GATE_SRC" -o "$TMP/gate_su.o"
python3 -B - "$TMP/gate_su.su" <<'PY'
import pathlib, sys

limit = 512
wrappers = {
    "ncclAllReduce", "ncclBroadcast", "ncclBcast", "ncclReduce",
    "ncclAllGather", "ncclReduceScatter", "ncclSend", "ncclRecv",
    "ncclGroupStart", "ncclGroupEnd", "ncclCommInitRank",
    "ncclCommInitRankConfig", "ncclCommInitRankScalable",
    "ncclCommInitAll", "ncclCommSplit", "ncclCommDestroy",
}
dlsym_wrappers = {f"dlsym_{w}" for w in wrappers}
entries = []
for line in pathlib.Path(sys.argv[1]).read_text(encoding="utf-8").splitlines():
    if not line.strip():
        continue
    loc, size_s, qual = line.split("\t")
    fn = loc.rsplit(":", 1)[-1]
    base = fn.split(".", 1)[0]
    entries.append((fn, base, int(size_s), qual.strip()))

seen_wrappers = set()
seen_slow = False
seen_unscoped = False
max_wrapper = 0
max_resolve = 0
max_gate_enter = 0
resolve_inlined = True
gate_enter_inlined = True
for fn, base, size, qual in entries:
    if base == "nccl_pick_unscoped":
        seen_unscoped = True
    if base in wrappers or base in dlsym_wrappers or base in ("resolve_nccl", "resolve_nccl_slow", "gate_enter"):
        if qual not in ("static", "dynamic,bounded"):
            sys.exit(f"ERROR: unbounded stack usage for {fn}: {size} {qual}")
        if size >= limit:
            sys.exit(f"ERROR: stack frame for {fn} is {size} B ({qual}), want < {limit} B")
        if base in wrappers:
            seen_wrappers.add(base)
            max_wrapper = max(max_wrapper, size)
        elif base == "resolve_nccl":
            resolve_inlined = False
            max_resolve = max(max_resolve, size)
        elif base == "resolve_nccl_slow":
            seen_slow = True
            max_resolve = max(max_resolve, size)
        elif base == "gate_enter":
            gate_enter_inlined = False
            max_gate_enter = max(max_gate_enter, size)

missing = sorted(wrappers - seen_wrappers)
if missing:
    sys.exit(f"ERROR: missing wrappers in -fstack-usage output: {missing}")
if not seen_slow:
    sys.exit("ERROR: resolve_nccl_slow missing from -fstack-usage output (expected noinline)")
if not seen_unscoped:
    sys.exit("ERROR: nccl_pick_unscoped missing from -fstack-usage output (expected noinline)")
gate_enter_desc = "inlined" if gate_enter_inlined else f"{max_gate_enter}B"
print(
    f"PASS gate_stack_usage (max_wrapper={max_wrapper}B, max_resolve={max_resolve}B, "
    f"gate_enter={gate_enter_desc}, resolve_nccl_inlined={str(resolve_inlined).lower()}, limit={limit}B)"
)
PY

cat > "$TMP/fake_cuda.c" <<'EOF'
#include <stdatomic.h>
_Atomic int fake_drv_query_calls = 0;
_Atomic int fake_drv_polls_before_ready = 0;
int cuStreamQuery(void *stream) {
	(void)stream;
	atomic_fetch_add(&fake_drv_query_calls, 1);
	int v = atomic_fetch_sub(&fake_drv_polls_before_ready, 1);
	return v > 0 ? 600 : 0;
}
EOF

gcc -std=gnu11 -O2 -Wall -Wextra -Werror -fPIC -shared "$TMP/fake_nccl.c" -o "$TMP/libnccl.so.2"
gcc -std=gnu11 -O2 -Wall -Wextra -Werror -fPIC -shared "$TMP/fake_cudart.c" -o "$TMP/libcudart.so.12"
gcc -std=gnu11 -O2 -Wall -Wextra -Werror -fPIC -shared -DNO_EVENTS "$TMP/fake_cudart.c" -o "$TMP/libcudart_noev.so.12"
gcc -std=gnu11 -O2 -Wall -Wextra -Werror -fPIC -shared "$TMP/fake_cuda.c" -o "$TMP/libcuda.so.1"

gcc -std=gnu11 -O2 -Wall -Wextra -Werror "$ROOT/test/gang/nccl_gate_test.c" \
  -L"$TMP" -Wl,-rpath,"$TMP" -l:libnccl.so.2 -l:libcudart.so.12 -ldl -lpthread -o "$TMP/gate_test"
gcc -std=gnu11 -O2 -Wall -Wextra -Werror "$ROOT/test/gang/nccl_gate_test.c" \
  -L"$TMP" -Wl,-rpath,"$TMP" -l:libnccl.so.2 -l:libcudart_noev.so.12 -ldl -lpthread -o "$TMP/gate_test_noev"
gcc -std=gnu11 -O2 -Wall -Wextra -Werror -DWITH_DRIVER_QUERY "$ROOT/test/gang/nccl_gate_test.c" \
  -L"$TMP" -Wl,-rpath,"$TMP" -l:libnccl.so.2 -l:libcudart_noev.so.12 -l:libcuda.so.1 -ldl -lpthread -o "$TMP/gate_test_drv"

LD_PRELOAD="$TMP/libhibernaut_nccl_gate.so" HIBERNAUT_GANG_CMD_PATH="$TMP/cmd_main" TEST_CASE=main "$TMP/gate_test"
LD_PRELOAD="$TMP/libhibernaut_nccl_gate.so" HIBERNAUT_GANG_CMD_PATH="$TMP/cmd_timeout" HIBERNAUT_GANG_SYNC_TIMEOUT_MS=80 TEST_CASE=sync_timeout "$TMP/gate_test"
LD_PRELOAD="$TMP/libhibernaut_nccl_gate.so" HIBERNAUT_GANG_CMD_PATH="$TMP/cmd_dead" TEST_CASE=drop_dead_stream "$TMP/gate_test"
LD_PRELOAD="$TMP/libhibernaut_nccl_gate.so" HIBERNAUT_GANG_CMD_PATH="$TMP/cmd_recerr" TEST_CASE=ev_record_error "$TMP/gate_test"
LD_PRELOAD="$TMP/libhibernaut_nccl_gate.so" HIBERNAUT_GANG_CMD_PATH="$TMP/cmd_ovf" TEST_CASE=stream_overflow_sticky "$TMP/gate_test"
LD_PRELOAD="$TMP/libhibernaut_nccl_gate.so" HIBERNAUT_GANG_CMD_PATH="$TMP/cmd_odd" TEST_CASE=odd_seq_futex "$TMP/gate_test"
LD_PRELOAD="$TMP/libhibernaut_nccl_gate.so" HIBERNAUT_GANG_CMD_PATH="$TMP/cmd_conc" TEST_CASE=concurrent "$TMP/gate_test"
LD_PRELOAD="$TMP/libhibernaut_nccl_gate.so" HIBERNAUT_GANG_CMD_PATH="$TMP/cmd_reent" TEST_CASE=reentrant "$TMP/gate_test"
LD_PRELOAD="$TMP/libhibernaut_nccl_gate.so" HIBERNAUT_GANG_CMD_PATH="$TMP/nonexistent" TEST_CASE=unmapped "$TMP/gate_test"
LD_PRELOAD="$TMP/libhibernaut_nccl_gate.so" HIBERNAUT_GANG_CMD_PATH="$TMP/cmd_fb" TEST_CASE=fallback_stream_sync "$TMP/gate_test_noev"
LD_PRELOAD="$TMP/libhibernaut_nccl_gate.so" HIBERNAUT_GANG_CMD_PATH="$TMP/cmd_drv" TEST_CASE=driver_query_fallback "$TMP/gate_test_drv"

cat > "$TMP/phdr_guard.c" <<'EOF'
#define _GNU_SOURCE
#include <dlfcn.h>
#include <link.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>

static __thread int in_phdr_cb = 0;
_Atomic int guard_phdr_calls = 0;
_Atomic int guard_dlopen_in_phdr = 0;

int dl_iterate_phdr(int (*callback)(struct dl_phdr_info *, size_t, void *), void *data) {
	typedef int (*fn_t)(int (*)(struct dl_phdr_info *, size_t, void *), void *);
	static fn_t real_fn = NULL;
	if (real_fn == NULL) {
		real_fn = (fn_t)dlsym(RTLD_NEXT, "dl_iterate_phdr");
	}
	atomic_fetch_add(&guard_phdr_calls, 1);
	in_phdr_cb++;
	int rc = real_fn(callback, data);
	in_phdr_cb--;
	return rc;
}

void *dlopen(const char *filename, int flags) {
	typedef void *(*fn_t)(const char *, int);
	static fn_t real_fn = NULL;
	if (real_fn == NULL) {
		real_fn = (fn_t)dlsym(RTLD_NEXT, "dlopen");
	}
	if (in_phdr_cb > 0) {
		atomic_fetch_add(&guard_dlopen_in_phdr, 1);
	}
	return real_fn(filename, flags);
}
EOF

cat > "$TMP/phdr_test.c" <<'EOF'
#define _GNU_SOURCE
#include <assert.h>
#include <dlfcn.h>
#include <stdatomic.h>
#include <stddef.h>
#include <stdio.h>
#include <stdlib.h>

int main(int argc, char **argv) {
	assert(argc == 2);
	void *h = dlopen(argv[1], RTLD_NOW | RTLD_LOCAL);
	assert(h != NULL);
	typedef int (*ar_fn)(const void *, void *, size_t, int, int, void *, void *);
	ar_fn ar = (ar_fn)dlsym(RTLD_DEFAULT, "ncclAllReduce");
	assert(ar != NULL);
	assert(ar(NULL, NULL, 4, 0, 0, NULL, (void *)0x1000) == 0);
	_Atomic int *phdr_calls = (_Atomic int *)dlsym(RTLD_DEFAULT, "guard_phdr_calls");
	_Atomic int *in_phdr = (_Atomic int *)dlsym(RTLD_DEFAULT, "guard_dlopen_in_phdr");
	assert(phdr_calls != NULL && in_phdr != NULL);
	assert(atomic_load(phdr_calls) >= 1);
	assert(atomic_load(in_phdr) == 0);
	dlclose(h);
	printf("PASS phdr_lookup_deferred_dlopen\n");
	return 0;
}
EOF

gcc -std=gnu11 -O2 -Wall -Wextra -Werror -fPIC -shared "$TMP/fake_nccl.c" -o "$TMP/libnccl.so.99.custom"
gcc -std=gnu11 -O2 -Wall -Wextra -Werror -fPIC -shared "$TMP/phdr_guard.c" -o "$TMP/libphdr_guard.so" -ldl
gcc -std=gnu11 -O2 -Wall -Wextra -Werror "$TMP/phdr_test.c" -ldl -o "$TMP/phdr_test"
LD_PRELOAD="$TMP/libphdr_guard.so:$TMP/libhibernaut_nccl_gate.so" HIBERNAUT_GANG_CMD_PATH="$TMP/nonexistent" \
  "$TMP/phdr_test" "$TMP/libnccl.so.99.custom"

cat > "$TMP/fake_nccl_full.c" <<'EOF'
#include <stdatomic.h>
#include <stddef.h>
#include <stdint.h>
typedef struct { char internal[128]; } ncclUniqueId;
_Atomic uint32_t fake_dlsym_call_mask = 0;
_Atomic int fake_dlsym_ar_calls = 0;
_Atomic int fake_dlsym_gs_calls = 0;
_Atomic int fake_dlsym_ge_calls = 0;
_Atomic int fake_dlsym_reentrant = 0;

int ncclGetVersion(int *v) { if (v) *v = 22105; return 0; }
int ncclAllReduce(const void *s, void *r, size_t c, int d, int o, void *cm, void *st) {
	(void)s; (void)r; (void)c; (void)d; (void)o; (void)cm; (void)st;
	atomic_fetch_or(&fake_dlsym_call_mask, 1u << 0);
	atomic_fetch_add(&fake_dlsym_ar_calls, 1);
	return 0;
}
int ncclBroadcast(const void *s, void *r, size_t c, int d, int root, void *cm, void *st) {
	(void)s; (void)r; (void)c; (void)d; (void)root; (void)cm; (void)st;
	atomic_fetch_or(&fake_dlsym_call_mask, 1u << 1);
	return 0;
}
int ncclBcast(void *b, size_t c, int d, int root, void *cm, void *st) {
	atomic_fetch_or(&fake_dlsym_call_mask, 1u << 2);
	if (atomic_load(&fake_dlsym_reentrant) != 0) {
		return ncclBroadcast(b, b, c, d, root, cm, st);
	}
	(void)b; (void)c; (void)d; (void)root; (void)cm; (void)st;
	return 0;
}
int ncclReduce(const void *s, void *r, size_t c, int d, int o, int root, void *cm, void *st) {
	(void)s; (void)r; (void)c; (void)d; (void)o; (void)root; (void)cm; (void)st;
	atomic_fetch_or(&fake_dlsym_call_mask, 1u << 3);
	return 0;
}
int ncclAllGather(const void *s, void *r, size_t c, int d, void *cm, void *st) {
	(void)s; (void)r; (void)c; (void)d; (void)cm; (void)st;
	atomic_fetch_or(&fake_dlsym_call_mask, 1u << 4);
	return 0;
}
int ncclReduceScatter(const void *s, void *r, size_t c, int d, int o, void *cm, void *st) {
	(void)s; (void)r; (void)c; (void)d; (void)o; (void)cm; (void)st;
	atomic_fetch_or(&fake_dlsym_call_mask, 1u << 5);
	return 0;
}
int ncclSend(const void *s, size_t c, int d, int peer, void *cm, void *st) {
	(void)s; (void)c; (void)d; (void)peer; (void)cm; (void)st;
	atomic_fetch_or(&fake_dlsym_call_mask, 1u << 6);
	return 0;
}
int ncclRecv(void *r, size_t c, int d, int peer, void *cm, void *st) {
	(void)r; (void)c; (void)d; (void)peer; (void)cm; (void)st;
	atomic_fetch_or(&fake_dlsym_call_mask, 1u << 7);
	return 0;
}
int ncclGroupStart(void) {
	atomic_fetch_or(&fake_dlsym_call_mask, 1u << 8);
	atomic_fetch_add(&fake_dlsym_gs_calls, 1);
	return 0;
}
int ncclGroupEnd(void) {
	atomic_fetch_or(&fake_dlsym_call_mask, 1u << 9);
	atomic_fetch_add(&fake_dlsym_ge_calls, 1);
	return 0;
}
int ncclCommInitRank(void **c, int n, ncclUniqueId u, int r) {
	(void)n; (void)u; (void)r;
	atomic_fetch_or(&fake_dlsym_call_mask, 1u << 10);
	*c = (void *)0x1;
	return 0;
}
int ncclCommInitRankConfig(void **c, int n, ncclUniqueId u, int r, void *cfg) {
	(void)n; (void)u; (void)r; (void)cfg;
	atomic_fetch_or(&fake_dlsym_call_mask, 1u << 11);
	*c = (void *)0x2;
	return 0;
}
int ncclCommInitRankScalable(void **c, int n, int r, int nid, ncclUniqueId *u, void *cfg) {
	(void)n; (void)r; (void)nid; (void)u; (void)cfg;
	atomic_fetch_or(&fake_dlsym_call_mask, 1u << 12);
	*c = (void *)0x3;
	return 0;
}
int ncclCommInitAll(void **c, int n, const int *devs) {
	(void)n; (void)devs;
	atomic_fetch_or(&fake_dlsym_call_mask, 1u << 13);
	*c = (void *)0x4;
	return 0;
}
int ncclCommSplit(void *c, int col, int k, void **nc, void *cfg) {
	(void)c; (void)col; (void)k; (void)cfg;
	atomic_fetch_or(&fake_dlsym_call_mask, 1u << 14);
	*nc = (void *)0x5;
	return 0;
}
int ncclCommDestroy(void *c) {
	(void)c;
	atomic_fetch_or(&fake_dlsym_call_mask, 1u << 15);
	return 0;
}
EOF

cat > "$TMP/fake_driver.c" <<'EOF'
#include <stdatomic.h>
_Atomic int fake_cuinit_calls = 0;
int cuInit(unsigned int flags) {
	(void)flags;
	atomic_fetch_add(&fake_cuinit_calls, 1);
	return 0;
}
int cuUnwrapped(void) { return 42; }
EOF

cat > "$TMP/dlsym_stub.c" <<'EOF'
#define _GNU_SOURCE
#include <dlfcn.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <string.h>

typedef void *(*dlsym_fn)(void *, const char *);
typedef int (*cu_init_fn)(unsigned int);
static _Atomic(dlsym_fn) g_raw = NULL;
static _Atomic(dlsym_fn) g_next = NULL;
static _Atomic(cu_init_fn) g_real_cuinit = NULL;
static _Thread_local bool tls_in_next = false;
_Atomic int stub_cuinit_calls = 0;

static int stub_cuInit(unsigned int flags) {
	atomic_fetch_add(&stub_cuinit_calls, 1);
	cu_init_fn fn = atomic_load(&g_real_cuinit);
	return fn ? fn(flags) : 3;
}

__attribute__((noinline))
static dlsym_fn stub_glibc_dlsym(void) {
	dlsym_fn fn = atomic_load(&g_raw);
	if (!fn) {
		fn = (dlsym_fn)dlvsym(RTLD_NEXT, "dlsym", "GLIBC_2.34");
		if (!fn) fn = (dlsym_fn)dlvsym(RTLD_NEXT, "dlsym", "GLIBC_2.2.5");
		if (!fn) fn = (dlsym_fn)dlvsym(RTLD_NEXT, "dlsym", "GLIBC_2.17");
		if (fn) atomic_store(&g_raw, fn);
	}
	return fn;
}

static dlsym_fn stub_next_dlsym(void) {
	dlsym_fn fn = atomic_load(&g_next);
	if (!fn) {
		dlsym_fn raw = stub_glibc_dlsym();
		if (!raw) return NULL;
		fn = (dlsym_fn)raw(RTLD_NEXT, "dlsym");
		if (!fn || fn == (dlsym_fn)dlsym) fn = raw;
		atomic_store(&g_next, fn);
	}
	return fn;
}

__attribute__((noinline))
static void *stub_dlsym_handle(void *handle, const char *name) {
	dlsym_fn raw = stub_glibc_dlsym();
	if (!raw) return NULL;
	void *addr = raw(handle, name);
	if (!addr) return NULL;
	if (strcmp(name, "cuInit") == 0) {
		atomic_store(&g_real_cuinit, (cu_init_fn)addr);
		return (void *)stub_cuInit;
	}
	if (!tls_in_next) {
		dlsym_fn next = stub_next_dlsym();
		if (next && next != raw) {
			tls_in_next = true;
			void *chained = next(handle, name);
			tls_in_next = false;
			return chained;
		}
	}
	return addr;
}

void *dlsym(void *handle, const char *name) {
	if (handle != RTLD_DEFAULT && handle != RTLD_NEXT) {
		return stub_dlsym_handle(handle, name);
	}
	dlsym_fn fn = stub_glibc_dlsym();
	if (!fn) return NULL;
#if defined(__has_attribute) && __has_attribute(musttail)
	__attribute__((musttail)) return fn(handle, name);
#else
	return fn(handle, name);
#endif
}
EOF

cat > "$TMP/dlsym_stub.ld" <<'EOF'
{
	global:
		dlsym;
		stub_cuinit_calls;
	local:
		*;
};
EOF

cat > "$TMP/reent_stub.c" <<'EOF'
#define _GNU_SOURCE
#include <dlfcn.h>
#include <stdatomic.h>
#include <stddef.h>
#include <stdlib.h>
typedef void *(*dlsym_fn)(void *, const char *);
_Atomic int reent_stub_calls = 0;
static _Thread_local int reent_depth = 0;
void *dlsym(void *handle, const char *name) {
	if (handle == RTLD_DEFAULT || handle == RTLD_NEXT) {
		dlsym_fn raw = (dlsym_fn)dlvsym(RTLD_NEXT, "dlsym", "GLIBC_2.34");
		return raw ? raw(handle, name) : NULL;
	}
	if (++reent_depth > 2) {
		abort();
	}
	atomic_fetch_add(&reent_stub_calls, 1);
	/* Deliberately call through the global GOT/PLT symbol to re-enter the upstream interposer. */
	dlsym_fn volatile top = &dlsym;
	void *res = top(handle, name);
	reent_depth--;
	return res;
}
EOF

cat > "$TMP/scope_priv.c" <<'EOF'
int scope_priv_secret(void) { return 777; }
int scope_layered(void) { return 22; }
EOF

cat > "$TMP/scope_plugin.c" <<'EOF'
#define _GNU_SOURCE
#include <dlfcn.h>
int scope_layered(void) { return 11; }
int plugin_lookup_default(void) {
	int (*fn)(void) = (int (*)(void))dlsym(RTLD_DEFAULT, "scope_priv_secret");
	return fn ? fn() : -1;
}
int plugin_lookup_next(void) {
	int (*fn)(void) = (int (*)(void))dlsym(RTLD_NEXT, "scope_layered");
	return fn ? fn() : -1;
}
EOF

# Deliberately omit "libnccl.so" from the filename to prove handle caching rather than phdr fallback.
"$CC" -std=gnu11 -O2 -Wall -Wextra -Werror -fPIC -shared "$TMP/fake_nccl_full.c" -o "$TMP/libxla_custom_coll.so"
"$CC" -std=gnu11 -O2 -Wall -Wextra -Werror -fPIC -shared "$TMP/fake_driver.c" -o "$TMP/libfake_driver.so"
"$CC" -std=gnu11 -O2 -Wall -Wextra -Werror -fPIC -shared \
  -Wl,-Bsymbolic-functions,--version-script="$TMP/dlsym_stub.ld" \
  "$TMP/dlsym_stub.c" -o "$TMP/libdlsym_stub.so" -ldl
"$CC" -std=gnu11 -O2 -Wall -Wextra -Werror -fPIC -shared "$TMP/reent_stub.c" -o "$TMP/libreent_stub.so" -ldl
"$CC" -std=gnu11 -O2 -Wall -Wextra -Werror -fPIC -shared "$TMP/scope_priv.c" -o "$TMP/libscope_priv.so"
"$CC" -std=gnu11 -O2 -Wall -Wextra -Werror -fPIC -shared "$TMP/scope_plugin.c" \
  -L"$TMP" -Wl,-rpath,"$TMP" -Wl,--no-as-needed -l:libscope_priv.so -ldl -o "$TMP/libscope_plugin.so"
"$CC" -std=gnu11 -O2 -Wall -Wextra -Werror "$ROOT/test/gang/nccl_gate_dlsym_test.c" \
  -ldl -lpthread -o "$TMP/gate_dlsym_test"

LD_PRELOAD="$TMP/libhibernaut_nccl_gate.so" HIBERNAUT_GANG_CMD_PATH="$TMP/cmd_dlsym_local" \
  TEST_CASE=local_gate "$TMP/gate_dlsym_test" "$TMP/libxla_custom_coll.so" "$TMP/libcudart.so.12"
LD_PRELOAD="$TMP/libdlsym_stub.so:$TMP/libhibernaut_nccl_gate.so" HIBERNAUT_GANG_CMD_PATH="$TMP/cmd_dlsym_sg" \
  TEST_CASE=chain "$TMP/gate_dlsym_test" "$TMP/libxla_custom_coll.so" "$TMP/libfake_driver.so" stub_then_gate
LD_PRELOAD="$TMP/libhibernaut_nccl_gate.so:$TMP/libdlsym_stub.so" HIBERNAUT_GANG_CMD_PATH="$TMP/cmd_dlsym_gs" \
  TEST_CASE=chain "$TMP/gate_dlsym_test" "$TMP/libxla_custom_coll.so" "$TMP/libfake_driver.so" gate_then_stub
LD_PRELOAD="$TMP/libhibernaut_nccl_gate.so:$TMP/libreent_stub.so" HIBERNAUT_GANG_CMD_PATH="$TMP/cmd_dlsym_reent" \
  TEST_CASE=reentrant_stub "$TMP/gate_dlsym_test" "$TMP/libxla_custom_coll.so"
LD_PRELOAD="$TMP/libhibernaut_nccl_gate.so" \
  TEST_CASE=caller_scope "$TMP/gate_dlsym_test" "$TMP/libscope_plugin.so" gate_only
LD_PRELOAD="$TMP/libdlsym_stub.so:$TMP/libhibernaut_nccl_gate.so" \
  TEST_CASE=caller_scope "$TMP/gate_dlsym_test" "$TMP/libscope_plugin.so" stub_then_gate
LD_PRELOAD="$TMP/libhibernaut_nccl_gate.so:$TMP/libdlsym_stub.so" \
  TEST_CASE=caller_scope "$TMP/gate_dlsym_test" "$TMP/libscope_plugin.so" gate_then_stub
LD_PRELOAD="$TMP/libhibernaut_nccl_gate.so" HIBERNAUT_GANG_CMD_PATH="$TMP/cmd_dlsym_stress_g" \
  TEST_CASE=stress "$TMP/gate_dlsym_test" "$TMP/libxla_custom_coll.so" gate_only
LD_PRELOAD="$TMP/libdlsym_stub.so:$TMP/libhibernaut_nccl_gate.so" HIBERNAUT_GANG_CMD_PATH="$TMP/cmd_dlsym_stress_sg" \
  TEST_CASE=stress "$TMP/gate_dlsym_test" "$TMP/libxla_custom_coll.so" stub_then_gate
LD_PRELOAD="$TMP/libhibernaut_nccl_gate.so:$TMP/libdlsym_stub.so" HIBERNAUT_GANG_CMD_PATH="$TMP/cmd_dlsym_stress_gs" \
  TEST_CASE=stress "$TMP/gate_dlsym_test" "$TMP/libxla_custom_coll.so" gate_then_stub
LD_PRELOAD="$TMP/libhibernaut_nccl_gate.so:$TMP/libreent_stub.so" HIBERNAUT_GANG_CMD_PATH="$TMP/cmd_dlsym_stress_r" \
  TEST_CASE=stress "$TMP/gate_dlsym_test" "$TMP/libxla_custom_coll.so" gate_then_reent

cat > "$TMP/fake_nccl_prov.c" <<'EOF'
#include <stdatomic.h>
#include <stddef.h>
#ifndef PROV_TAG
#define PROV_TAG 0
#endif
_Atomic int prov_ar_calls = 0;
_Atomic int prov_bc_calls = 0;
int ncclAllReduce(const void *s, void *r, size_t c, int d, int o, void *cm, void *st) {
	(void)s; (void)r; (void)c; (void)d; (void)o; (void)cm; (void)st;
	atomic_fetch_add(&prov_ar_calls, 1);
	return 0;
}
int ncclBroadcast(const void *s, void *r, size_t c, int d, int root, void *cm, void *st) {
	(void)s; (void)r; (void)c; (void)d; (void)root; (void)cm; (void)st;
	atomic_fetch_add(&prov_bc_calls, 1);
	return 0;
}
int ncclCommDestroy(void *c) {
	(void)c;
	return PROV_TAG;
}
int ncclGroupStart(void) { return 0; }
int ncclGroupEnd(void) { return 0; }
EOF

cat > "$TMP/nccl_plugin.c" <<'EOF'
#include <stddef.h>
extern int ncclAllReduce(const void *, void *, size_t, int, int, void *, void *);
extern int ncclBroadcast(const void *, void *, size_t, int, int, void *, void *);
extern int ncclCommDestroy(void *);
int plugin_call_ar(const void *s, void *r, size_t c, int d, int o, void *cm, void *st) {
	int rc = ncclAllReduce(s, r, c, d, o, cm, st);
	__asm__ volatile("" : "+r"(rc));
	return rc;
}
int plugin_call_bc(const void *s, void *r, size_t c, int d, int root, void *cm, void *st) {
	int rc = ncclBroadcast(s, r, c, d, root, cm, st);
	__asm__ volatile("" : "+r"(rc));
	return rc;
}
int plugin_call_destroy(void *c) {
	int rc = ncclCommDestroy(c);
	__asm__ volatile("" : "+r"(rc));
	return rc;
}
int plugin_tail_destroy(void *c) {
	return ncclCommDestroy(c);
}
EOF

cat > "$TMP/nccl_plugin_mid.c" <<'EOF'
int plugin_mid_marker(void) { return 1; }
EOF

cat > "$TMP/upstream_nccl.c" <<'EOF'
#define _GNU_SOURCE
#include <dlfcn.h>
#include <stdatomic.h>
#include <stddef.h>
#include <stdlib.h>
_Atomic int upstream_ar_calls = 0;
static _Thread_local int depth = 0;
int ncclAllReduce(const void *s, void *r, size_t c, int d, int o, void *cm, void *st) {
	typedef int (*fn_t)(const void *, void *, size_t, int, int, void *, void *);
	if (++depth > 1) abort();
	atomic_fetch_add(&upstream_ar_calls, 1);
	static fn_t next_fn = NULL;
	if (next_fn == NULL) {
		next_fn = (fn_t)dlsym(RTLD_NEXT, "ncclAllReduce");
	}
	int rc = next_fn ? next_fn(s, r, c, d, o, cm, st) : 99;
	depth--;
	return rc;
}
EOF

cat > "$TMP/fail_noload.c" <<'EOF'
#define _GNU_SOURCE
#include <dlfcn.h>
#include <stdatomic.h>
#include <stddef.h>
#include <string.h>
_Atomic int fail_noload_enabled = 0;
_Atomic int fail_noload_allow_hits = -1;
_Atomic int fail_noload_blocked = 0;
const char *volatile fail_noload_substr = NULL;
void *dlopen(const char *filename, int flags) {
	typedef void *(*fn_t)(const char *, int);
	static fn_t real_fn = NULL;
	if (real_fn == NULL) {
		real_fn = (fn_t)dlsym(RTLD_NEXT, "dlopen");
	}
	if ((flags & RTLD_NOLOAD) != 0) {
		if (atomic_load(&fail_noload_enabled) != 0) {
			atomic_fetch_add(&fail_noload_blocked, 1);
			return NULL;
		}
		int allow = atomic_load(&fail_noload_allow_hits);
		if (allow >= 0) {
			const char *sub = fail_noload_substr;
			if (sub == NULL || (filename != NULL && strstr(filename, sub) != NULL)) {
				if (allow == 0) {
					atomic_fetch_add(&fail_noload_blocked, 1);
					return NULL;
				}
				atomic_fetch_sub(&fail_noload_allow_hits, 1);
			}
		}
	}
	return real_fn(filename, flags);
}
EOF

cat > "$TMP/nonpie_plt_test.c" <<'EOF'
#define _GNU_SOURCE
#include <assert.h>
#include <dlfcn.h>
#include <fcntl.h>
#include <link.h>
#include <stdatomic.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

extern int ncclAllReduce(const void *, void *, size_t, int, int, void *, void *);
typedef int (*ar_fn)(const void *, void *, size_t, int, int, void *, void *);
/* Taking the address in .text of a non-PIE executable forces a canonical PLT entry (SHN_UNDEF). */
__attribute__((noinline))
static ar_fn take_canon_ar(void) {
	return &ncclAllReduce;
}

struct gate_status {
	uint32_t magic;
	uint32_t version;
	_Atomic uint32_t flags;
	_Atomic uint32_t waiting;
	_Atomic uint64_t entered;
	_Atomic uint64_t issued;
};

int main(void) {
	const char *cmd_path = getenv("HIBERNAUT_GANG_CMD_PATH");
	assert(cmd_path != NULL);
	int fd = open(cmd_path, O_RDWR | O_CREAT | O_TRUNC, 0444);
	assert(fd >= 0);
	uint8_t page[4096];
	memset(page, 0, sizeof(page));
	uint32_t magic = 0x474e4748u, ver = 1u, seq = 2u;
	memcpy(page + 0, &magic, 4);
	memcpy(page + 4, &ver, 4);
	memcpy(page + 8, &seq, 4);
	assert(pwrite(fd, page, sizeof(page), 0) == (ssize_t)sizeof(page));
	close(fd);

	struct gate_status *st = (struct gate_status *)dlsym(RTLD_DEFAULT, "hibernaut_gate_status");
	assert(st != NULL && st->magic == 0x53474e48u);
	ar_fn canon_ar = take_canon_ar();
	Dl_info gate_info, main_info, canon_info;
	void *sym_extra = NULL;
	assert(dladdr(st, &gate_info) != 0);
	assert(dladdr((void *)&main, &main_info) != 0);
	assert(dladdr1((void *)canon_ar, &canon_info, &sym_extra, RTLD_DL_SYMENT) != 0);
	assert(canon_info.dli_fbase == main_info.dli_fbase);
	assert(canon_info.dli_fbase != gate_info.dli_fbase);
	const ElfW(Sym) *syment = (const ElfW(Sym) *)sym_extra;
	assert(syment != NULL && syment->st_shndx == SHN_UNDEF);

	void *self_h = dlopen(NULL, RTLD_LAZY);
	assert(self_h != NULL);
	(void)dlerror();
	ar_fn got = (ar_fn)dlsym(self_h, "ncclAllReduce");
	assert(got != NULL && dlerror() == NULL);
	assert(got == canon_ar);
	assert(got(NULL, NULL, 4, 0, 0, NULL, (void *)0x1000) == 0);
	assert(ncclAllReduce(NULL, NULL, 4, 0, 0, NULL, (void *)0x1000) == 0);
	assert(atomic_load(&st->entered) == 2 && atomic_load(&st->issued) == 2);
	assert((atomic_load(&st->flags) & (1u << 7)) == 0);
	assert(dlclose(self_h) == 0);
	printf("PASS dlsym_nonpie_canonical_plt\n");
	return 0;
}
EOF

"$CC" -std=gnu11 -O2 -Wall -Wextra -Werror -fPIC -shared -DPROV_TAG=11 \
  -Wl,-soname,libnccl.so.91.a "$TMP/fake_nccl_prov.c" -o "$TMP/libnccl.so.91.a"
"$CC" -std=gnu11 -O2 -Wall -Wextra -Werror -fPIC -shared -DPROV_TAG=22 \
  -Wl,-soname,libnccl.so.92.b "$TMP/fake_nccl_prov.c" -o "$TMP/libnccl.so.92.b"
"$CC" -std=gnu11 -O2 -Wall -Wextra -Werror -fPIC -shared -DPROV_TAG=11 \
  -Wl,-soname,libcustom_coll_a.so "$TMP/fake_nccl_prov.c" -o "$TMP/libcustom_coll_a.so"
"$CC" -std=gnu11 -O2 -Wall -Wextra -Werror -fPIC -shared -DPROV_TAG=22 \
  -Wl,-soname,libcustom_coll_b.so "$TMP/fake_nccl_prov.c" -o "$TMP/libcustom_coll_b.so"
"$CC" -std=gnu11 -O2 -Wall -Wextra -Werror -fPIC -shared "$TMP/nccl_plugin.c" \
  -L"$TMP" -Wl,-rpath,"$TMP" -Wl,--no-as-needed -l:libnccl.so.91.a -o "$TMP/libplugin_a.so"
"$CC" -std=gnu11 -O2 -Wall -Wextra -Werror -fPIC -shared "$TMP/nccl_plugin.c" \
  -L"$TMP" -Wl,-rpath,"$TMP" -Wl,--no-as-needed -l:libnccl.so.92.b -o "$TMP/libplugin_b.so"
"$CC" -std=gnu11 -O2 -Wall -Wextra -Werror -fPIC -shared "$TMP/nccl_plugin.c" \
  -L"$TMP" -Wl,-rpath,"$TMP" -Wl,--no-as-needed -l:libcustom_coll_a.so -o "$TMP/libplugin_ca.so"
"$CC" -std=gnu11 -O2 -Wall -Wextra -Werror -fPIC -shared "$TMP/nccl_plugin.c" \
  -L"$TMP" -Wl,-rpath,"$TMP" -Wl,--no-as-needed -l:libcustom_coll_b.so -o "$TMP/libplugin_cb.so"
"$CC" -std=gnu11 -O2 -Wall -Wextra -Werror -fPIC -shared \
  -Wl,-soname,libplugin_mid_b.so "$TMP/nccl_plugin_mid.c" \
  -L"$TMP" -Wl,-rpath,"$TMP" -Wl,--no-as-needed -l:libnccl.so.92.b -o "$TMP/libplugin_mid_b.so"
"$CC" -std=gnu11 -O2 -Wall -Wextra -Werror -fPIC -shared "$TMP/nccl_plugin.c" \
  -L"$TMP" -Wl,-rpath,"$TMP" -Wl,--no-as-needed -l:libplugin_mid_b.so -o "$TMP/libplugin_transit_b.so"
# Verify transitive DT_NEEDED chain: transit -> mid -> B (no direct transit -> B edge).
readelf -d "$TMP/libplugin_transit_b.so" | grep -q '(NEEDED).*\[libplugin_mid_b\.so\]'
if readelf -d "$TMP/libplugin_transit_b.so" | grep -q '(NEEDED).*\[libnccl\.so\.92\.b\]'; then
  echo "ERROR: libplugin_transit_b.so unexpectedly has direct DT_NEEDED on libnccl.so.92.b" >&2
  exit 1
fi
readelf -d "$TMP/libplugin_mid_b.so" | grep -q '(NEEDED).*\[libnccl\.so\.92\.b\]'
# Include "libnccl.so" in the upstream wrapper filename so Step 3 phdr order filtering is exercised too.
"$CC" -std=gnu11 -O2 -Wall -Wextra -Werror -fPIC -shared "$TMP/upstream_nccl.c" -o "$TMP/libnccl.so.0.upstream" -ldl
"$CC" -std=gnu11 -O2 -Wall -Wextra -Werror -fPIC -shared "$TMP/fail_noload.c" -o "$TMP/libfail_noload.so" -ldl
"$CC" -std=gnu11 -O2 -Wall -Wextra -Werror -fno-pic -fno-pie -no-pie "$TMP/nonpie_plt_test.c" \
  -L"$TMP" -Wl,-rpath,"$TMP" -l:libnccl.so.2 -ldl -o "$TMP/nonpie_plt_test"

LD_PRELOAD="$TMP/libhibernaut_nccl_gate.so" HIBERNAUT_GANG_CMD_PATH="$TMP/cmd_nonpie" \
  "$TMP/nonpie_plt_test"
LD_PRELOAD="$TMP/libnccl.so.0.upstream:$TMP/libhibernaut_nccl_gate.so" HIBERNAUT_GANG_CMD_PATH="$TMP/cmd_upstream" \
  TEST_CASE=upstream_preload "$TMP/gate_dlsym_test" "$TMP/libnccl.so.0.upstream" "$TMP/libnccl.so.91.a"
LD_PRELOAD="$TMP/libhibernaut_nccl_gate.so" HIBERNAUT_GANG_CMD_PATH="$TMP/cmd_mp_df" \
  TEST_CASE=multi_provider_direct_first "$TMP/gate_dlsym_test" \
  "$TMP/libnccl.so.91.a" "$TMP/libnccl.so.92.b" "$TMP/libplugin_a.so" "$TMP/libplugin_b.so"
LD_PRELOAD="$TMP/libhibernaut_nccl_gate.so" HIBERNAUT_GANG_CMD_PATH="$TMP/cmd_mp_ef" \
  TEST_CASE=multi_provider_explicit_first "$TMP/gate_dlsym_test" \
  "$TMP/libnccl.so.91.a" "$TMP/libnccl.so.92.b" "$TMP/libplugin_a.so" "$TMP/libplugin_b.so"
LD_PRELOAD="$TMP/libhibernaut_nccl_gate.so" HIBERNAUT_GANG_CMD_PATH="$TMP/cmd_mp_ab" \
  TEST_CASE=multi_provider_two_explicit "$TMP/gate_dlsym_test" "$TMP/libnccl.so.91.a" "$TMP/libnccl.so.92.b" a_then_b
LD_PRELOAD="$TMP/libhibernaut_nccl_gate.so" HIBERNAUT_GANG_CMD_PATH="$TMP/cmd_mp_ba" \
  TEST_CASE=multi_provider_two_explicit "$TMP/gate_dlsym_test" "$TMP/libnccl.so.92.b" "$TMP/libnccl.so.91.a" b_then_a
LD_PRELOAD="$TMP/libhibernaut_nccl_gate.so" HIBERNAUT_GANG_CMD_PATH="$TMP/cmd_lr_exp" \
  TEST_CASE=lazy_retain_then_explicit "$TMP/gate_dlsym_test" "$TMP/libnccl.so.91.a"
LD_PRELOAD="$TMP/libhibernaut_nccl_gate.so" HIBERNAUT_GANG_CMD_PATH="$TMP/cmd_lr_only" \
  TEST_CASE=lazy_retain_only "$TMP/gate_dlsym_test" "$TMP/libnccl.so.91.a"
LD_PRELOAD="$TMP/libfail_noload.so:$TMP/libhibernaut_nccl_gate.so" HIBERNAUT_GANG_CMD_PATH="$TMP/cmd_ret_fail" \
  TEST_CASE=retain_failure "$TMP/gate_dlsym_test" "$TMP/libxla_custom_coll.so" "$TMP/libnccl.so.91.a"
LD_PRELOAD="$TMP/libhibernaut_nccl_gate.so" HIBERNAUT_GANG_CMD_PATH="$TMP/cmd_plt_eb_pb" \
  TEST_CASE=plt_explicit_b_plugin_b "$TMP/gate_dlsym_test" \
  "$TMP/libnccl.so.91.a" "$TMP/libnccl.so.92.b" "$TMP/libplugin_b.so"
LD_PRELOAD="$TMP/libhibernaut_nccl_gate.so" HIBERNAUT_GANG_CMD_PATH="$TMP/cmd_plt_ea_pb" \
  TEST_CASE=plt_explicit_a_plugin_b "$TMP/gate_dlsym_test" \
  "$TMP/libnccl.so.91.a" "$TMP/libnccl.so.92.b" "$TMP/libplugin_b.so"
LD_PRELOAD="$TMP/libhibernaut_nccl_gate.so" HIBERNAUT_GANG_CMD_PATH="$TMP/cmd_plt_cab" \
  TEST_CASE=plt_custom_ab "$TMP/gate_dlsym_test" \
  "$TMP/libcustom_coll_a.so" "$TMP/libcustom_coll_b.so" "$TMP/libplugin_cb.so"
LD_PRELOAD="$TMP/libhibernaut_nccl_gate.so" HIBERNAUT_GANG_CMD_PATH="$TMP/cmd_plt_calt" \
  TEST_CASE=plt_custom_alternate "$TMP/gate_dlsym_test" \
  "$TMP/libcustom_coll_a.so" "$TMP/libcustom_coll_b.so" "$TMP/libplugin_ca.so" "$TMP/libplugin_cb.so"
LD_PRELOAD="$TMP/libhibernaut_nccl_gate.so" HIBERNAUT_GANG_CMD_PATH="$TMP/cmd_plt_tr" \
  TEST_CASE=plt_transitive "$TMP/gate_dlsym_test" \
  "$TMP/libnccl.so.91.a" "$TMP/libnccl.so.92.b" "$TMP/libplugin_mid_b.so" "$TMP/libplugin_transit_b.so"
LD_PRELOAD="$TMP/libhibernaut_nccl_gate.so" HIBERNAUT_GANG_CMD_PATH="$TMP/cmd_plt_alt" \
  TEST_CASE=plt_warm_alternate "$TMP/gate_dlsym_test" \
  "$TMP/libnccl.so.91.a" "$TMP/libnccl.so.92.b" "$TMP/libplugin_a.so" "$TMP/libplugin_b.so"
LD_PRELOAD="$TMP/libhibernaut_nccl_gate.so" HIBERNAUT_GANG_CMD_PATH="$TMP/cmd_plt_cyc" \
  TEST_CASE=plt_unload_cycles "$TMP/gate_dlsym_test" \
  "$TMP/libnccl.so.91.a" "$TMP/libnccl.so.92.b" "$TMP/libplugin_a.so" "$TMP/libplugin_b.so"
LD_PRELOAD="$TMP/libhibernaut_nccl_gate.so" HIBERNAUT_GANG_CMD_PATH="$TMP/cmd_plt_um" \
  TEST_CASE=plt_unscoped_main "$TMP/gate_dlsym_test" \
  "$TMP/libnccl.so.91.a" "$TMP/libnccl.so.92.b"
LD_PRELOAD="$TMP/libhibernaut_nccl_gate.so" HIBERNAUT_GANG_CMD_PATH="$TMP/cmd_plt_ut" \
  TEST_CASE=plt_unscoped_tailcall "$TMP/gate_dlsym_test" \
  "$TMP/libnccl.so.91.a" "$TMP/libnccl.so.92.b" "$TMP/libplugin_b.so"
LD_PRELOAD="$TMP/libfail_noload.so:$TMP/libhibernaut_nccl_gate.so" HIBERNAUT_GANG_CMD_PATH="$TMP/cmd_plt_sruo" \
  TEST_CASE=plt_selective_retain_unscoped_open "$TMP/gate_dlsym_test" "$TMP/libnccl.so.91.a"
LD_PRELOAD="$TMP/libfail_noload.so:$TMP/libhibernaut_nccl_gate.so" HIBERNAUT_GANG_CMD_PATH="$TMP/cmd_plt_sruh" \
  TEST_CASE=plt_selective_retain_unscoped_hold "$TMP/gate_dlsym_test" "$TMP/libnccl.so.91.a"
LD_PRELOAD="$TMP/libfail_noload.so:$TMP/libhibernaut_nccl_gate.so" HIBERNAUT_GANG_CMD_PATH="$TMP/cmd_plt_srs" \
  TEST_CASE=plt_selective_retain_scoped "$TMP/gate_dlsym_test" "$TMP/libnccl.so.91.a" "$TMP/libplugin_a.so"

cat > "$TMP/dummy_empty.c" <<'EOF'
int dummy_empty_marker(void) { return 1; }
EOF

cat > "$TMP/phdr_inject.c" <<'EOF'
#define _GNU_SOURCE
#include <dlfcn.h>
#include <link.h>
#include <stdatomic.h>
#include <stddef.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

_Atomic int phdr_inject_enabled = 0;
_Atomic int phdr_inject_hits = 0;
_Atomic int phdr_inject_in_walk = 0;
_Atomic int phdr_inject_forker_go = 0;

struct fake_seg {
	ElfW(Dyn) dyn[4];
	char str[64];
};
static _Alignas(64) struct fake_seg g_seg;
static ElfW(Phdr) g_phdrs[2];
static char g_long_name[17000];

int dl_iterate_phdr(int (*callback)(struct dl_phdr_info *, size_t, void *), void *data) {
	typedef int (*fn_t)(int (*)(struct dl_phdr_info *, size_t, void *), void *);
	static fn_t real_fn = NULL;
	if (real_fn == NULL) {
		real_fn = (fn_t)dlsym(RTLD_NEXT, "dl_iterate_phdr");
	}
	int rc = real_fn(callback, data);
	if (atomic_load(&phdr_inject_enabled) == 0) {
		return rc;
	}
	const char *mode = getenv("PHDR_INJECT_MODE");
	if (mode == NULL) {
		return rc;
	}
	if (strcmp(mode, "hold_once") == 0) {
		if (atomic_exchange(&phdr_inject_enabled, 0) == 1) {
			const struct timespec step = {.tv_sec = 0, .tv_nsec = 100000l};
			const struct timespec hold = {.tv_sec = 0, .tv_nsec = 10000000l};
			atomic_fetch_add(&phdr_inject_hits, 1);
			atomic_store(&phdr_inject_in_walk, 1);
			for (int i = 0; i < 10000 && atomic_load(&phdr_inject_forker_go) == 0; i++) {
				(void)nanosleep(&step, NULL);
			}
			(void)nanosleep(&hold, NULL);
			atomic_store(&phdr_inject_in_walk, 0);
		}
		return rc;
	}
	if (rc != 0) {
		return rc;
	}
	struct dl_phdr_info info;
	memset(&info, 0, sizeof(info));
	if (strcmp(mode, "long_name") == 0) {
		memset(g_long_name, 'a', sizeof(g_long_name) - 1u);
		memcpy(g_long_name, "/libnccl.so.", 12u);
		g_long_name[sizeof(g_long_name) - 1u] = '\0';
		info.dlpi_addr = 0x1000;
		info.dlpi_name = g_long_name;
	} else {
		memset(&g_seg, 0, sizeof(g_seg));
		memset(g_phdrs, 0, sizeof(g_phdrs));
		uintptr_t base = (uintptr_t)&g_seg;
		uintptr_t str_abs = (uintptr_t)g_seg.str;
		size_t str_rel = offsetof(struct fake_seg, str);
		const char *inject_name = getenv("PHDR_INJECT_NAME");
		info.dlpi_addr = (ElfW(Addr))base;
		info.dlpi_name = (inject_name != NULL && inject_name[0] != '\0') ? inject_name : "/nonexistent/libopaque.so";
		info.dlpi_phdr = g_phdrs;
		info.dlpi_phnum = 2;
		g_phdrs[0].p_type = PT_LOAD;
		g_phdrs[0].p_flags = PF_R;
		g_phdrs[0].p_vaddr = 0;
		g_phdrs[0].p_memsz = sizeof(g_seg);
		g_phdrs[1].p_type = PT_DYNAMIC;
		g_phdrs[1].p_flags = PF_R;
		g_phdrs[1].p_vaddr = 0;
		g_phdrs[1].p_memsz = sizeof(g_seg.dyn);
		if (strcmp(mode, "bad_soname_oob") == 0) {
			memcpy(g_seg.str, "libother.so", 12u);
			g_seg.dyn[0] = (ElfW(Dyn)){.d_tag = DT_STRTAB, .d_un.d_ptr = (ElfW(Addr))str_abs};
			g_seg.dyn[1] = (ElfW(Dyn)){.d_tag = DT_STRSZ, .d_un.d_val = 16u};
			g_seg.dyn[2] = (ElfW(Dyn)){.d_tag = DT_SONAME, .d_un.d_val = 16u};
			g_seg.dyn[3] = (ElfW(Dyn)){.d_tag = DT_NULL};
		} else if (strcmp(mode, "bad_soname_nonul") == 0) {
			memset(g_seg.str, 'x', sizeof(g_seg.str));
			g_seg.dyn[0] = (ElfW(Dyn)){.d_tag = DT_STRTAB, .d_un.d_ptr = (ElfW(Addr))str_abs};
			g_seg.dyn[1] = (ElfW(Dyn)){.d_tag = DT_STRSZ, .d_un.d_val = 16u};
			g_seg.dyn[2] = (ElfW(Dyn)){.d_tag = DT_SONAME, .d_un.d_val = 1u};
			g_seg.dyn[3] = (ElfW(Dyn)){.d_tag = DT_NULL};
		} else if (strcmp(mode, "bad_soname_nodtnull") == 0) {
			memcpy(g_seg.str, "libother.so", 12u);
			g_seg.dyn[0] = (ElfW(Dyn)){.d_tag = DT_STRTAB, .d_un.d_ptr = (ElfW(Addr))str_abs};
			g_seg.dyn[1] = (ElfW(Dyn)){.d_tag = DT_STRSZ, .d_un.d_val = 16u};
			g_seg.dyn[2] = (ElfW(Dyn)){.d_tag = DT_SONAME, .d_un.d_val = 0u};
			g_seg.dyn[3] = (ElfW(Dyn)){.d_tag = DT_FLAGS, .d_un.d_val = 0u};
		} else if (strcmp(mode, "bad_soname_both_abs_rel") == 0) {
			info.dlpi_addr = 16u;
			g_phdrs[0].p_vaddr = (ElfW(Addr))(base - 16u);
			g_phdrs[1].p_vaddr = (ElfW(Addr))(base - 16u);
			memcpy(g_seg.str, "libother.so", 12u);
			memcpy(g_seg.str + 16u, "libother.so", 12u);
			g_seg.dyn[0] = (ElfW(Dyn)){.d_tag = DT_STRTAB, .d_un.d_ptr = (ElfW(Addr))str_abs};
			g_seg.dyn[1] = (ElfW(Dyn)){.d_tag = DT_STRSZ, .d_un.d_val = 16u};
			g_seg.dyn[2] = (ElfW(Dyn)){.d_tag = DT_SONAME, .d_un.d_val = 0u};
			g_seg.dyn[3] = (ElfW(Dyn)){.d_tag = DT_NULL};
		} else if (strcmp(mode, "absent_soname_ok") == 0) {
			g_seg.dyn[0] = (ElfW(Dyn)){.d_tag = DT_STRTAB, .d_un.d_ptr = 0};
			g_seg.dyn[1] = (ElfW(Dyn)){.d_tag = DT_STRSZ, .d_un.d_val = 0};
			g_seg.dyn[2] = (ElfW(Dyn)){.d_tag = DT_NULL};
		} else if (strcmp(mode, "rel_soname_wrap_ok") == 0) {
			ElfW(Addr) link_base = (ElfW(Addr))(base + 0x1000000u);
			info.dlpi_addr = (ElfW(Addr))base - link_base; /* wraps below link address */
			g_phdrs[0].p_vaddr = link_base;
			g_phdrs[1].p_vaddr = link_base;
			memcpy(g_seg.str, "libother.so", 12u);
			g_seg.dyn[0] = (ElfW(Dyn)){.d_tag = DT_STRTAB, .d_un.d_ptr = link_base + (ElfW(Addr))str_rel};
			g_seg.dyn[1] = (ElfW(Dyn)){.d_tag = DT_STRSZ, .d_un.d_val = 16u};
			g_seg.dyn[2] = (ElfW(Dyn)){.d_tag = DT_SONAME, .d_un.d_val = 0u};
			g_seg.dyn[3] = (ElfW(Dyn)){.d_tag = DT_NULL};
		} else {
			abort();
		}
	}
	atomic_fetch_add(&phdr_inject_hits, 1);
	return callback(&info, sizeof(info), data);
}
EOF

"$CC" -std=gnu11 -O2 -Wall -Wextra -Werror -fPIC -shared "$TMP/dummy_empty.c" -o "$TMP/libdummy.so"
"$CC" -std=gnu11 -O2 -Wall -Wextra -Werror -fPIC -shared "$TMP/dummy_empty.c" -o "$TMP/libnccl.so.99.empty"
"$CC" -std=gnu11 -O2 -Wall -Wextra -Werror -fPIC -shared -DPROV_TAG=11 \
  -Wl,-soname,libnccl.so.2 "$TMP/fake_nccl_prov.c" -o "$TMP/libalias_a.so"
"$CC" -std=gnu11 -O2 -Wall -Wextra -Werror -fPIC -shared -DPROV_TAG=22 \
  -Wl,-soname,libnccl.so.2 "$TMP/fake_nccl_prov.c" -o "$TMP/libalias_b.so"
"$CC" -std=gnu11 -O2 -Wall -Wextra -Werror -fPIC -shared "$TMP/phdr_inject.c" -o "$TMP/libphdr_inject.so" -ldl

LD_PRELOAD="$TMP/libhibernaut_nccl_gate.so" HIBERNAUT_GANG_CMD_PATH="$TMP/cmd_plt_lg" \
  TEST_CASE=plt_late_global "$TMP/gate_dlsym_test" \
  "$TMP/libnccl.so.91.a" "$TMP/libnccl.so.92.b" "$TMP/libplugin_b.so" "$TMP/libdummy.so"
LD_PRELOAD="$TMP/libhibernaut_nccl_gate.so" HIBERNAUT_GANG_CMD_PATH="$TMP/cmd_plt_eg" \
  TEST_CASE=plt_early_global "$TMP/gate_dlsym_test" \
  "$TMP/libnccl.so.91.a" "$TMP/libplugin_b.so" "$TMP/libdummy.so"
LD_PRELOAD="$TMP/libhibernaut_nccl_gate.so" HIBERNAUT_GANG_CMD_PATH="$TMP/cmd_plt_prom" \
  TEST_CASE=plt_promote_local_to_global "$TMP/gate_dlsym_test" \
  "$TMP/libnccl.so.91.a" "$TMP/libnccl.so.92.b" "$TMP/libplugin_a.so" "$TMP/libplugin_b.so" "$TMP/libdummy.so"
LD_PRELOAD="$TMP/libfail_noload.so:$TMP/libhibernaut_nccl_gate.so" HIBERNAUT_GANG_CMD_PATH="$TMP/cmd_plt_cnf" \
  TEST_CASE=plt_caller_noload_fail "$TMP/gate_dlsym_test" "$TMP/libcustom_coll_a.so" "$TMP/libplugin_cb.so"
LD_PRELOAD="$TMP/libfail_noload.so:$TMP/libhibernaut_nccl_gate.so" HIBERNAUT_GANG_CMD_PATH="$TMP/cmd_plt_cnfs" \
  TEST_CASE=plt_caller_noload_fail_scoped "$TMP/gate_dlsym_test" \
  "$TMP/libnccl.so.91.a" "$TMP/libplugin_ca.so" "$TMP/libplugin_cb.so"
LD_PRELOAD="$TMP/libhibernaut_nccl_gate.so" HIBERNAUT_GANG_CMD_PATH="$TMP/cmd_plt_sa1" \
  TEST_CASE=plt_soname_alias_single "$TMP/gate_dlsym_test" "$TMP/libalias_a.so"
LD_PRELOAD="$TMP/libhibernaut_nccl_gate.so" HIBERNAUT_GANG_CMD_PATH="$TMP/cmd_plt_sa2" \
  TEST_CASE=plt_soname_alias_double "$TMP/gate_dlsym_test" "$TMP/libalias_a.so" "$TMP/libalias_b.so"
for mode in long_name bad_soname_oob bad_soname_nonul bad_soname_nodtnull bad_soname_both_abs_rel; do
  LD_PRELOAD="$TMP/libphdr_inject.so:$TMP/libhibernaut_nccl_gate.so" HIBERNAUT_GANG_CMD_PATH="$TMP/cmd_pi_$mode" \
    PHDR_INJECT_MODE="$mode" TEST_CASE=plt_phdr_inject "$TMP/gate_dlsym_test" "$TMP/libnccl.so.91.a" 2 1 "$mode"
done
LD_PRELOAD="$TMP/libphdr_inject.so:$TMP/libhibernaut_nccl_gate.so" HIBERNAUT_GANG_CMD_PATH="$TMP/cmd_pi_bad_soname_oob_match" \
  PHDR_INJECT_MODE=bad_soname_oob PHDR_INJECT_NAME="$TMP/libnccl.so.91.a" \
  TEST_CASE=plt_phdr_inject "$TMP/gate_dlsym_test" "$TMP/libnccl.so.91.a" 2 1 bad_soname_oob_matching_path
for mode in absent_soname_ok rel_soname_wrap_ok; do
  LD_PRELOAD="$TMP/libphdr_inject.so:$TMP/libhibernaut_nccl_gate.so" HIBERNAUT_GANG_CMD_PATH="$TMP/cmd_pi_$mode" \
    PHDR_INJECT_MODE="$mode" TEST_CASE=plt_phdr_inject "$TMP/gate_dlsym_test" "$TMP/libnccl.so.91.a" 11 0 "$mode"
done
LD_PRELOAD="$TMP/libhibernaut_nccl_gate.so" HIBERNAUT_GANG_CMD_PATH="$TMP/cmd_plt_stk" \
  TEST_CASE=plt_min_stack_thread "$TMP/gate_dlsym_test" "$TMP/libnccl.so.91.a" "$TMP/libplugin_b.so"
LD_PRELOAD="$TMP/libhibernaut_nccl_gate.so" HIBERNAUT_GANG_CMD_PATH="$TMP/cmd_plt_fork" \
  TEST_CASE=plt_fork_concurrent_dlopen "$TMP/gate_dlsym_test" "$TMP/libplugin_a.so" "$TMP/libdummy.so"
LD_PRELOAD="$TMP/libhibernaut_nccl_gate.so" HIBERNAUT_GANG_CMD_PATH="$TMP/cmd_plt_fork_early" \
  TEST_CASE=plt_fork_early_atfork_dlsym "$TMP/gate_dlsym_test" "$TMP/libnccl.so.91.a" "$TMP/libplugin_a.so"
LD_PRELOAD="$TMP/libhibernaut_nccl_gate.so" HIBERNAUT_GANG_CMD_PATH="$TMP/cmd_plt_fork_early_phdr" \
  TEST_CASE=plt_fork_early_atfork_foreign_phdr "$TMP/gate_dlsym_test" "$TMP/libnccl.so.91.a" "$TMP/libplugin_a.so"
LD_PRELOAD="$TMP/libphdr_guard.so:$TMP/libhibernaut_nccl_gate.so" HIBERNAUT_GANG_CMD_PATH="$TMP/cmd_plt_fork_early_cached" \
  TEST_CASE=plt_fork_early_atfork_cached_wrappers "$TMP/gate_dlsym_test" "$TMP/libnccl.so.91.a"
LD_PRELOAD="$TMP/libphdr_inject.so:$TMP/libhibernaut_nccl_gate.so" HIBERNAUT_GANG_CMD_PATH="$TMP/cmd_plt_fork_cancel" \
  PHDR_INJECT_MODE=hold_once TEST_CASE=plt_fork_cancel "$TMP/gate_dlsym_test" "$TMP/libplugin_a.so"
LD_PRELOAD="$TMP/libhibernaut_nccl_gate.so" HIBERNAUT_GANG_CMD_PATH="$TMP/cmd_plt_fork_cancel_mm" \
  TEST_CASE=plt_fork_cancel_atfork_mismatch "$TMP/gate_dlsym_test" "$TMP/libplugin_a.so" "$TMP/libnccl.so.92.b"
LD_PRELOAD="$TMP/libhibernaut_nccl_gate.so" HIBERNAUT_GANG_CMD_PATH="$TMP/cmd_plt_wlb" \
  TEST_CASE=plt_unscoped_warm_then_load_b "$TMP/gate_dlsym_test" "$TMP/libnccl.so.91.a" "$TMP/libnccl.so.92.b"
LD_PRELOAD="$TMP/libhibernaut_nccl_gate.so" HIBERNAUT_GANG_CMD_PATH="$TMP/cmd_plt_wgb" \
  TEST_CASE=plt_unscoped_warm_then_global_b "$TMP/gate_dlsym_test" "$TMP/libnccl.so.91.a" "$TMP/libnccl.so.92.b"
LD_PRELOAD="$TMP/libfail_noload.so:$TMP/libhibernaut_nccl_gate.so" HIBERNAUT_GANG_CMD_PATH="$TMP/cmd_plt_wgbrf" \
  TEST_CASE=plt_unscoped_warm_then_global_b_retain_fail "$TMP/gate_dlsym_test" "$TMP/libnccl.so.91.a" "$TMP/libnccl.so.92.b"
LD_PRELOAD="$TMP/libhibernaut_nccl_gate.so" HIBERNAUT_GANG_CMD_PATH="$TMP/cmd_plt_web" \
  TEST_CASE=plt_unscoped_warm_then_explicit_b "$TMP/gate_dlsym_test" "$TMP/libnccl.so.91.a" "$TMP/libcustom_coll_b.so"
LD_PRELOAD="$TMP/libhibernaut_nccl_gate.so" HIBERNAUT_GANG_CMD_PATH="$TMP/cmd_plt_sm" \
  TEST_CASE=plt_custom_fallback_saw_match "$TMP/gate_dlsym_test" "$TMP/libcustom_coll_a.so" "$TMP/libnccl.so.99.empty"
LD_PRELOAD="$TMP/libhibernaut_nccl_gate.so" HIBERNAUT_GANG_CMD_PATH="$TMP/cmd_plt_pp" \
  TEST_CASE=plt_custom_fallback_pinned_plt "$TMP/gate_dlsym_test" "$TMP/libcustom_coll_a.so" "$TMP/libplugin_ca.so"

echo "ALL_NCCL_GATE_TESTS_PASSED"
