// SPDX-FileCopyrightText: Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

//go:build !linux || (!amd64 && !arm64)

package cuda

import "errors"

func readTraceePCAndSP(_ int) (pc, sp uint64, err error) {
	return 0, 0, errors.ErrUnsupported
}
