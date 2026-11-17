// SPDX-FileCopyrightText: Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

//go:build linux && amd64

package cuda

import "golang.org/x/sys/unix"

func readTraceePCAndSP(tid int) (pc, sp uint64, err error) {
	var regs unix.PtraceRegs
	if err := unix.PtraceGetRegs(tid, &regs); err != nil {
		return 0, 0, err
	}
	return regs.Rip, regs.Rsp, nil
}
