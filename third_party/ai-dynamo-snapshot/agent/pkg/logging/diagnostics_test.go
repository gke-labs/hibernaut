// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// Modifications Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

package logging

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLastCRIUError(t *testing.T) {
	tests := []struct {
		name string
		log  string
		want string
	}{
		{
			name: "reports the fatal error, not an earlier one",
			log: `(00.010231) 1: Error (criu/mount.c:2051): binfmt_misc: Operation not permitted
(00.054120) 1: Warn  (criu/mount-v2.c:301): mnt-v2: Unable to set group
(00.082397) 1: Error (criu/mount-v2.c:634): mnt-v2: Can't stat mountpoint /tmp/.criu.mntns.x/mnt-0000011107/cache/vllm: No such file or directory
(00.083100) Error (criu/cr-restore.c:1273): 1 exited, status=1
(00.083487) Error (criu/cr-restore.c:2390): Restoring FAILED.
`,
			want: "mnt-v2: Can't stat mountpoint /tmp/.criu.mntns.x/mnt-0000011107/cache/vllm: No such file or directory",
		},
		{
			name: "skips trailing cgroupd socket teardown error after restore failure",
			log: `(01.219412) 39: Error (criu/pie/restorer.c:2606): sys_prctl(PR_SET_MM, PR_SET_MM_MAP) failed with -9
(01.240010) Error (criu/cr-restore.c:1273): 39 exited, status=1
(01.241200) Error (criu/cr-restore.c:2390): Restoring FAILED.
(01.241350) Error (criu/cgroup.c:1994): cg: cgroupd: recv req error: No such file or directory
`,
			want: "sys_prctl(PR_SET_MM, PR_SET_MM_MAP) failed with -9",
		},
		{
			name: "falls back to a task exit when nothing else failed",
			log: `(00.083100) Error (criu/cr-restore.c:1277): 7 killed by signal 9: Killed
(00.083487) Error (criu/cr-restore.c:2390): Restoring FAILED.
`,
			want: "7 killed by signal 9: Killed",
		},
		{
			name: "skips restorer fail and cgroupd teardown errors to surface pie root cause",
			log: `(00.109500) pie: 42: Error (criu/pie/restorer.c:2606): sys_prctl(PR_SET_MM, PR_SET_MM_MAP) failed with -9
(00.109550) pie: 42: Error (criu/pie/restorer.c:2620): Restorer fail 42
(00.110100) Error (criu/cr-restore.c:1273): 42 exited, status=255
(00.110200) Error (criu/cgroup.c:412): cg: cgroupd: recv req error: No such file or directory
(00.110300) Error (criu/cr-restore.c:2390): Restoring FAILED.
`,
			want: "sys_prctl(PR_SET_MM, PR_SET_MM_MAP) failed with -9",
		},
		{
			name: "summary alone is not a cause",
			log:  "(00.083487) Error (criu/cr-restore.c:2390): Restoring FAILED.\n",
		},
		{
			name: "no errors",
			log:  "(00.000001) Restore finished successfully. Tasks resumed.\n",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := lastCRIUError(tc.log); got != tc.want {
				t.Errorf("lastCRIUError() = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestLastRestoreErrorPrefersWorkDir(t *testing.T) {
	workDir := t.TempDir()
	checkpointDir := t.TempDir()
	writeRestoreLog(t, workDir, "(00.1) 1: Error (criu/files.c:10): work dir error\n")
	writeRestoreLog(t, checkpointDir, "(00.1) 1: Error (criu/files.c:10): checkpoint dir error\n")

	if got := LastRestoreError(checkpointDir, workDir); got != "work dir error" {
		t.Errorf("LastRestoreError() = %q, want work dir error", got)
	}
	if got := LastRestoreError(checkpointDir, ""); got != "checkpoint dir error" {
		t.Errorf("LastRestoreError() without work dir = %q, want checkpoint dir error", got)
	}
	if got := LastRestoreError(t.TempDir(), ""); got != "" {
		t.Errorf("LastRestoreError() without restore.log = %q, want empty", got)
	}
}

func writeRestoreLog(t *testing.T, dir, content string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, "restore.log"), []byte(content), 0o600); err != nil {
		t.Fatalf("write restore.log: %v", err)
	}
}
