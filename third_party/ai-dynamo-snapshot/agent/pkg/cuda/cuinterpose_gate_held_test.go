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

package cuda

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/require"
)

func TestGateHeldQuiesceRetryBudget(t *testing.T) {
	now := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	require.Equal(t, 15*time.Second, gateHeldQuiesceRetryBudget(now, time.Time{}, context.Background()))
	require.Equal(t, 15*time.Second, gateHeldQuiesceRetryBudget(now, now.Add(200*time.Second), context.Background()))
	require.Equal(t, 10*time.Second, gateHeldQuiesceRetryBudget(now, now.Add(50*time.Second), context.Background()))
	require.Equal(t, time.Duration(0), gateHeldQuiesceRetryBudget(now, now.Add(-time.Second), context.Background()))

	ctx, cancel := context.WithDeadline(context.Background(), now.Add(25*time.Second))
	defer cancel()
	require.Equal(t, 5*time.Second, gateHeldQuiesceRetryBudget(now, now.Add(100*time.Second), ctx))
}

func TestQuiesceGateHeldSkipsLaggingReopenAndRetriesOnceStopped(t *testing.T) {
	runCase := func(t *testing.T, failCount int, allHeld bool, cutRem time.Duration) (err error, coordLines []string, lock2Count int, sawTracedOnCheck bool) {
		t.Helper()
		fakeNSenter(t)
		child1 := startQuiesceTargetChild(t, false)
		child2 := startQuiesceTargetChild(t, false)
		pid1 := child1.cmd.Process.Pid
		pid2 := child2.cmd.Process.Pid
		tid1 := child1.pidsByRole["pt_autograd_0"]
		tid2 := child2.pidsByRole["pt_autograd_0"]

		dir := t.TempDir()
		eventsFile := filepath.Join(dir, "coord.log")
		countFile := filepath.Join(dir, "lock2.cnt")
		coordBin := filepath.Join(dir, "fake-coord.sh")
		require.NoError(t, os.WriteFile(coordBin, []byte(fmt.Sprintf("#!/bin/sh\nprintf 'coord:%%s\\n' \"$*\" >> %q\nexit 0\n", eventsFile)), 0o700))

		installFakeCUDAHelper(t, fmt.Sprintf(`
pid=""
action=""
get_tid=0
while [ $# -gt 0 ]; do
  case "$1" in
    --pid) pid="$2"; shift 2 ;;
    --action) action="$2"; shift 2 ;;
    --get-restore-tid) get_tid=1; shift ;;
    --get-state) echo running; exit 0 ;;
    *) shift ;;
  esac
done
if [ "$get_tid" -eq 1 ]; then
  if [ "$pid" = "%d" ]; then echo %d; exit 0; fi
  if [ "$pid" = "%d" ]; then echo %d; exit 0; fi
  exit 1
fi
if [ "$action" = "lock" ]; then
  if [ "$pid" = "%d" ]; then
    cnt=0
    if [ -f %q ]; then cnt=$(cat %q); fi
    cnt=$((cnt + 1))
    echo "$cnt" > %q
    if [ "$cnt" -le %d ]; then
      echo "CUDA_ERROR_NOT_READY" >&2
      exit 1
    fi
  fi
  exit 0
fi
if [ "$action" = "unlock" ]; then
  exit 0
fi
exit 1
`, pid1, child1.pidsByRole["restore-tid"], pid2, child2.pidsByRole["restore-tid"], pid2, countFile, countFile, countFile, failCount))

		t.Setenv(QuiesceRetryMinEnv, "5")
		t.Setenv(QuiesceRetryJitterEnv, "0")

		target := CuInterposeTarget{
			ProcRoot:      "/proc",
			HostPID:       pid1,
			NamespacePIDs: []int{pid1, pid2},
			Binary:        coordBin,
		}
		ctx := WithQuiesceCuInterposeTarget(context.Background(), target)
		ctx = WithGateHeldQuiesce(ctx, GateHeldQuiesceOptions{
			CutDeadline: time.Now().Add(cutRem),
			AllRanksHeld: func(context.Context) bool {
				sawTracedOnCheck = readTaskKernelState(t, pid1, tid1) == 't' && readTaskKernelState(t, pid2, tid2) == 't'
				return allHeld
			},
		})
		release, qErr := QuiesceProcessTreeForCuInterpose(ctx, []int{pid1, pid2}, "", logr.Discard())
		if qErr == nil {
			require.Equal(t, byte('t'), readTaskKernelState(t, pid1, tid1))
			require.Equal(t, byte('t'), readTaskKernelState(t, pid2, tid2))
			defer release()
		}
		if raw, rErr := os.ReadFile(eventsFile); rErr == nil && strings.TrimSpace(string(raw)) != "" {
			coordLines = strings.Split(strings.TrimSpace(string(raw)), "\n")
		}
		if raw, rErr := os.ReadFile(countFile); rErr == nil {
			_, _ = fmt.Sscanf(strings.TrimSpace(string(raw)), "%d", &lock2Count)
		}
		return qErr, coordLines, lock2Count, sawTracedOnCheck
	}

	t.Run("succeeds_on_single_stopped_retry_without_reopening_hooks", func(t *testing.T) {
		err, coordLines, lock2Count, traced := runCase(t, 1, true, 60*time.Second)
		require.NoError(t, err)
		require.True(t, traced, "both ranks must stay TASK_TRACED before retry")
		require.Equal(t, 2, lock2Count)
		require.Len(t, coordLines, 1, "must pause once and never resume lagging-rank hooks: %v", coordLines)
		require.Contains(t, coordLines[0], "--pause-hooks")
	})

	t.Run("fails_after_single_retry_without_third_attempt", func(t *testing.T) {
		err, _, lock2Count, traced := runCase(t, 2, true, 60*time.Second)
		require.Error(t, err)
		require.Contains(t, err.Error(), "gate-held stopped retry")
		require.True(t, traced)
		require.Equal(t, 2, lock2Count)
	})

	t.Run("skips_retry_when_not_all_ranks_held", func(t *testing.T) {
		err, _, lock2Count, _ := runCase(t, 1, false, 60*time.Second)
		require.Error(t, err)
		require.Contains(t, err.Error(), "not all ranks remain held")
		require.Equal(t, 1, lock2Count)
	})

	t.Run("skips_retry_when_cut_budget_exhausted", func(t *testing.T) {
		err, _, lock2Count, _ := runCase(t, 1, true, 10*time.Millisecond)
		require.Error(t, err)
		require.Contains(t, err.Error(), "insufficient gate-held retry budget")
		require.Equal(t, 1, lock2Count)
	})
}
