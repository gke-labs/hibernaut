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

package dataplane

import (
	"errors"
	"strings"
	"testing"

	"golang.org/x/sys/unix"
)

func TestWithNetNSRestoresOnPanicAndPreservesLockOnFailure(t *testing.T) {
	openDummy := func(t *testing.T) *NetNS {
		t.Helper()
		fd, err := unix.Open("/dev/null", unix.O_RDONLY|unix.O_CLOEXEC, 0)
		if err != nil {
			t.Fatalf("open /dev/null: %v", err)
		}
		ns := &NetNS{fd: fd, label: "dummy"}
		t.Cleanup(func() { _ = ns.Close() })
		return ns
	}

	t.Run("entry_failure_unlocks_without_restore", func(t *testing.T) {
		ns := openDummy(t)
		var locks, unlocks, calls int
		err := withNetNS(ns, func() error {
			t.Fatal("fn must not run when setns entry fails")
			return nil
		}, func(int, int) error {
			calls++
			return errors.New("eperm")
		}, func() { locks++ }, func() { unlocks++ })
		if err == nil || calls != 1 || locks != 1 || unlocks != 1 {
			t.Fatalf("unexpected result: err=%v calls=%d locks=%d unlocks=%d", err, calls, locks, unlocks)
		}
	})

	t.Run("panic_with_restore_success_restores_before_close_and_unlocks", func(t *testing.T) {
		ns := openDummy(t)
		var locks, unlocks, calls int
		var restoreFDOpen bool
		var recovered any
		func() {
			defer func() { recovered = recover() }()
			_ = withNetNS(ns, func() error {
				panic("boom")
			}, func(fd, nstype int) error {
				calls++
				if nstype != unix.CLONE_NEWNET {
					t.Errorf("unexpected nstype %d", nstype)
				}
				if calls == 2 {
					var st unix.Stat_t
					restoreFDOpen = unix.Fstat(fd, &st) == nil
					if unlocks != 0 {
						t.Errorf("expected restore before unlock, got unlocks=%d", unlocks)
					}
				}
				return nil
			}, func() { locks++ }, func() { unlocks++ })
		}()
		if recovered != "boom" || calls != 2 || !restoreFDOpen || locks != 1 || unlocks != 1 {
			t.Fatalf("unexpected result: recovered=%v calls=%d fdOpen=%v locks=%d unlocks=%d",
				recovered, calls, restoreFDOpen, locks, unlocks)
		}
	})

	t.Run("panic_with_restore_failure_keeps_thread_locked", func(t *testing.T) {
		ns := openDummy(t)
		var locks, unlocks, calls int
		var recovered any
		func() {
			defer func() { recovered = recover() }()
			_ = withNetNS(ns, func() error {
				panic("boom")
			}, func(int, int) error {
				calls++
				if calls == 2 {
					return errors.New("restore failed")
				}
				return nil
			}, func() { locks++ }, func() { unlocks++ })
		}()
		if recovered != "boom" || calls != 2 || locks != 1 || unlocks != 0 {
			t.Fatalf("expected locked thread on failed restore during panic: recovered=%v calls=%d locks=%d unlocks=%d",
				recovered, calls, locks, unlocks)
		}
	})

	t.Run("fn_error_and_restore_failure_combines_error_and_keeps_locked", func(t *testing.T) {
		ns := openDummy(t)
		var locks, unlocks, calls int
		fnErr := errors.New("inner error")
		err := withNetNS(ns, func() error {
			return fnErr
		}, func(int, int) error {
			calls++
			if calls == 2 {
				return errors.New("restore failed")
			}
			return nil
		}, func() { locks++ }, func() { unlocks++ })
		if !errors.Is(err, fnErr) || !strings.Contains(err.Error(), "restore failed") || locks != 1 || unlocks != 0 {
			t.Fatalf("unexpected result: err=%v locks=%d unlocks=%d", err, locks, unlocks)
		}
	})
}
