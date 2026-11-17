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

package internalauth

import (
	"encoding/json"
	"slices"
	"testing"

	specs "github.com/opencontainers/runtime-spec/specs-go"
	"github.com/stretchr/testify/require"
)

func TestPrestopTokenRoundTripAndTamperRejection(t *testing.T) {
	key := []byte("0123456789abcdef0123456789abcdef")
	nonce, err := GenerateRandomHex(16)
	require.NoError(t, err)
	require.Len(t, nonce, 32)

	tok := ComputePrestopToken(key, "ml-team", "hibernaut-spot-job", nonce)
	require.NotEmpty(t, tok)
	require.True(t, VerifyPrestopToken(key, "ml-team", "hibernaut-spot-job", nonce, tok))

	// Reject cross-namespace, cross-workload, cross-nonce, wrong-key, and empty tokens.
	require.False(t, VerifyPrestopToken(key, "other-ns", "hibernaut-spot-job", nonce, tok))
	require.False(t, VerifyPrestopToken(key, "ml-team", "other-job", nonce, tok))
	require.False(t, VerifyPrestopToken(key, "ml-team", "hibernaut-spot-job", "deadbeef", tok))
	require.False(t, VerifyPrestopToken([]byte("wrong-key"), "ml-team", "hibernaut-spot-job", nonce, tok))
	require.False(t, VerifyPrestopToken(key, "ml-team", "hibernaut-spot-job", nonce, ""))
}

func TestGenerateRuntimeDefaultBlockIOUringProfile(t *testing.T) {
	raw, err := GenerateRuntimeDefaultBlockIOUringProfile()
	require.NoError(t, err)

	var prof specs.LinuxSeccomp
	require.NoError(t, json.Unmarshal(raw, &prof))
	require.Equal(t, specs.ActErrno, prof.DefaultAction)

	var ioUringRuleFound bool
	var allowedNames []string
	for _, r := range prof.Syscalls {
		if r.Action == specs.ActAllow {
			allowedNames = append(allowedNames, r.Names...)
		}
		if r.Action == specs.ActErrno && r.ErrnoRet != nil && *r.ErrnoRet == 38 {
			if slices.Contains(r.Names, "io_uring_setup") &&
				slices.Contains(r.Names, "io_uring_enter") &&
				slices.Contains(r.Names, "io_uring_register") {
				ioUringRuleFound = true
			}
		}
	}
	require.True(t, ioUringRuleFound, "expected explicit ENOSYS=38 rule for io_uring syscalls")
	require.NotContains(t, allowedNames, "io_uring_setup")
	require.NotContains(t, allowedNames, "io_uring_enter")
	require.NotContains(t, allowedNames, "io_uring_register")

	// Dangerous kernel escape syscalls must NOT be allowed by RuntimeDefault.
	for _, dangerous := range []string{"mount", "umount2", "kexec_load", "init_module", "finit_module", "bpf", "unshare", "setns", "userfaultfd", "perf_event_open", "reboot"} {
		require.NotContains(t, allowedNames, dangerous)
	}

	// Standard container and multi-NUMA PyTorch/NCCL topology syscalls must be allowed.
	for _, needed := range []string{"read", "write", "futex", "ioctl", "mmap", "get_mempolicy", "mbind", "set_mempolicy"} {
		require.Contains(t, allowedNames, needed)
	}

	// arch_prctl must NOT be unconditionally allowed without args; instead,
	// arg0 != 0x1023 is allowed and arg0 == 0x1023 (ARCH_REQ_XCOMP_PERM) returns EINVAL (22).
	var archPrctlUnconditionalAllow bool
	var archPrctlConditionalAllow bool
	var archPrctlAMXDeny bool
	for _, r := range prof.Syscalls {
		if !slices.Contains(r.Names, "arch_prctl") {
			continue
		}
		if r.Action == specs.ActAllow && len(r.Args) == 0 {
			archPrctlUnconditionalAllow = true
		}
		if r.Action == specs.ActAllow && len(r.Args) == 1 &&
			r.Args[0].Index == 0 && r.Args[0].Value == ArchPrctlReqXcompPerm && r.Args[0].Op == specs.OpNotEqual {
			archPrctlConditionalAllow = true
		}
		if r.Action == specs.ActErrno && r.ErrnoRet != nil && *r.ErrnoRet == 22 && len(r.Args) == 1 &&
			r.Args[0].Index == 0 && r.Args[0].Value == ArchPrctlReqXcompPerm && r.Args[0].Op == specs.OpEqualTo {
			archPrctlAMXDeny = true
		}
	}
	require.False(t, archPrctlUnconditionalAllow, "arch_prctl must not have an unconditional SCMP_ACT_ALLOW rule that shadows AMX filtering")
	require.True(t, archPrctlConditionalAllow, "expected conditional SCMP_ACT_ALLOW rule for arch_prctl(op != 0x1023)")
	require.True(t, archPrctlAMXDeny, "expected explicit SCMP_ACT_ERRNO(EINVAL=22) rule for arch_prctl(ARCH_REQ_XCOMP_PERM=0x1023)")
}

func TestPass1ReinvocationNonceHMAC(t *testing.T) {
	key := []byte("0123456789abcdef0123456789abcdef")
	otherKey := []byte("fedcba9876543210fedcba9876543210")

	// Named Pod with entrypointOnly=false.
	nonceNamed := SignPass1ReinvocationNonce(key, 1798000000, "aabbccddeeff0011", "team-a", "job-0", "", false)
	require.NotEmpty(t, nonceNamed)
	ts, epOnly, ok := VerifyPass1ReinvocationNonce(key, nonceNamed, "team-a", "job-0", "")
	require.True(t, ok)
	require.Equal(t, int64(1798000000), ts)
	require.False(t, epOnly)

	// GenerateName Job Pod (empty podName) with entrypointOnly=true.
	nonceGen := SignPass1ReinvocationNonce(key, 1798000010, "1122334455667788", "team-a", "", "my-job-", true)
	require.NotEmpty(t, nonceGen)
	tsGen, epGen, okGen := VerifyPass1ReinvocationNonce(key, nonceGen, "team-a", "", "my-job-")
	require.True(t, okGen)
	require.Equal(t, int64(1798000010), tsGen)
	require.True(t, epGen)

	// Reject wrong key, wrong namespace, wrong podName/generateName, or malformed nonces.
	_, _, okWrongKey := VerifyPass1ReinvocationNonce(otherKey, nonceNamed, "team-a", "job-0", "")
	require.False(t, okWrongKey)
	_, _, okWrongNS := VerifyPass1ReinvocationNonce(key, nonceNamed, "team-b", "job-0", "")
	require.False(t, okWrongNS)
	_, _, okWrongName := VerifyPass1ReinvocationNonce(key, nonceNamed, "team-a", "job-1", "")
	require.False(t, okWrongName)
	_, _, okWrongGen := VerifyPass1ReinvocationNonce(key, nonceGen, "team-a", "", "other-job-")
	require.False(t, okWrongGen)
	_, _, okForged := VerifyPass1ReinvocationNonce(key, "forged-nonce", "team-a", "job-0", "")
	require.False(t, okForged)
}
