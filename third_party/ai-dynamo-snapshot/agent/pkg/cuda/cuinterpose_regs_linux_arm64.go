// SPDX-FileCopyrightText: Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

//go:build linux && arm64

package cuda

import "golang.org/x/sys/unix"

func readTraceePCAndSP(tid int) (pc, sp uint64, err error) {
	var regs unix.PtraceRegsArm64
	if err := unix.PtraceGetRegSetArm64(tid, unix.NT_PRSTATUS, &regs); err != nil {
		return 0, 0, err
	}
	return regs.Pc, regs.Sp, nil
}
