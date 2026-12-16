// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// Modifications Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

package compat

import (
	"sort"
	"strconv"
	"strings"

	digest "github.com/opencontainers/go-digest"
	"k8s.io/apimachinery/pkg/api/resource"
)

// CheckCPUArch refuses a restore onto a different instruction set. A checkpoint
// holds register state, and CRIU has nowhere to put an x86 register file on an
// ARM core, so this one can never be waived by a bigger machine or a newer
// driver - it is the hardest of the rules.
const CheckCPUArch Check = "cpu-arch"

var cpuArchCheck = check{
	name:    CheckCPUArch,
	gate:    GatePreflight,
	compare: func(source, target Environment) []Mismatch { return mustMatch(source.CPUArch, target.CPUArch) },
}

// CheckCPUFeatureSet refuses a restore onto a CPU missing user-space instruction
// set extensions present on the capture host (such as AVX-512 or SVE),
// preventing runtime SIGILL faults in restored processes. Intel AMX (amx_*) is
// intentionally excluded because Hibernaut's injected seccomp profile blocks AMX
// activation on every mutated Pod.
const CheckCPUFeatureSet Check = "cpu-features"

var cpuFeaturesCheck = check{
	name: CheckCPUFeatureSet,
	gate: GatePreflight,
	compare: func(source, target Environment) []Mismatch {
		if len(source.CPUFeatures) == 0 || len(target.CPUFeatures) == 0 {
			return nil
		}
		missing := missingCPUFeatures(source.CPUFeatures, target.CPUFeatures)
		if len(missing) == 0 {
			return nil
		}
		return []Mismatch{{
			Source: strings.Join(missing, ","),
			Target: "missing",
		}}
	},
}

// CheckCPUFeatures verifies that hostFeatures provides every user-space ISA
// extension recorded in snapshotFeatures. Empty snapshotFeatures (legacy
// manifests) always pass; volatile hypervisor, power, topology, and mitigation
// flags are ignored.
func CheckCPUFeatures(snapshotFeatures, hostFeatures []string) error {
	if len(snapshotFeatures) == 0 {
		return nil
	}
	missing := missingCPUFeatures(snapshotFeatures, hostFeatures)
	if len(missing) == 0 {
		return nil
	}
	return NewIncompatibleError(GatePreflight, []Mismatch{{
		Check:  CheckCPUFeatureSet,
		Source: strings.Join(missing, ","),
		Target: "missing",
	}})
}

var userSpaceISAExactFlags = map[string]bool{
	// x86_64 scalar, SIMD, crypto, bit manipulation, and state-save ISA flags.
	// OS/hypervisor-gated control features such as cet_ibt, cet_ss, ospke, and
	// pku are intentionally excluded so host kernel or microcode updates across
	// nodes do not spuriously reject compatible checkpoints.
	"3dnow":         true,
	"3dnowext":      true,
	"3dnowprefetch": true,
	"abm":           true,
	"adx":           true,
	"aes":           true,
	"bmi1":          true,
	"bmi2":          true,
	"clflush":       true,
	"clflushopt":    true,
	"clwb":          true,
	"clzero":        true,
	"cmov":          true,
	"cmpccxadd":     true,
	"cx16":          true,
	"cx8":           true,
	"f16c":          true,
	"fma":           true,
	"fma4":          true,
	"fpu":           true,
	"fsgsbase":      true,
	"gfni":          true,
	"hle":           true,
	"lahf_lm":       true,
	"lzcnt":         true,
	"mmx":           true,
	"mmxext":        true,
	"movbe":         true,
	"movdir64b":     true,
	"movdiri":       true,
	"osxsave":       true,
	"pclmulqdq":     true,
	"pni":           true,
	"popcnt":        true,
	"prefetchi":     true,
	"raoint":        true,
	"rdpid":         true,
	"rdrand":        true,
	"rdseed":        true,
	"rdtscp":        true,
	"rtm":           true,
	"serialize":     true,
	"sha512":        true,
	"sha_ni":        true,
	"sm3":           true,
	"sm4":           true,
	"tbm":           true,
	"uintr":         true,
	"vaes":          true,
	"vpclmulqdq":    true,
	"waitpkg":       true,
	"xop":           true,
	"xsave":         true,
	"xsavec":        true,
	"xsaveopt":      true,
	"xsaves":        true,

	// arm64 ELF_HWCAP / ELF_HWCAP2 user-space ISA flags.
	"afp":     true,
	"atomics": true,
	"bf16":    true,
	"bti":     true,
	"crc32":   true,
	"cssc":    true,
	"dcpodp":  true,
	"dcpop":   true,
	"dgh":     true,
	"dit":     true,
	"ebf16":   true,
	"ecv":     true,
	"fcma":    true,
	"flagm":   true,
	"flagm2":  true,
	"fp":      true,
	"fphp":    true,
	"frint":   true,
	"hbc":     true,
	"i8mm":    true,
	"ilrcpc":  true,
	"jscvt":   true,
	"lrcpc":   true,
	"lrcpc3":  true,
	"mops":    true,
	"mte":     true,
	"mte3":    true,
	"paca":    true,
	"pacg":    true,
	"pmull":   true,
	"rng":     true,
	"rpres":   true,
	"rprfm":   true,
	"sb":      true,
	"sha1":    true,
	"sha2":    true,
	"sha3":    true,
	"sme2":    true,
	"sme2p1":  true,
	"uscat":   true,
	"wfxt":    true,
}

// userSpaceISAPrefixes lists user-space ISA prefixes required on the restore host.
// Intel AMX ("amx_") is intentionally excluded because Hibernaut's injected seccomp
// profile blocks AMX on every mutated Pod, so cross-generation restores from AMX-capable
// hosts (such as c3/c4/g2/a3) to non-AMX hosts never SIGILL on AMX instructions.
var userSpaceISAPrefixes = []string{
	"sse",
	"ssse",
	"avx",
	"asimd",
	"sve",
	"sme_",
}

func isUserSpaceISAFeature(flag string) bool {
	if userSpaceISAExactFlags[flag] {
		return true
	}
	for _, prefix := range userSpaceISAPrefixes {
		if strings.HasPrefix(flag, prefix) {
			return true
		}
	}
	return false
}

func missingCPUFeatures(snapshotFeatures, hostFeatures []string) []string {
	hostSet := make(map[string]bool, len(hostFeatures))
	for _, raw := range hostFeatures {
		if flag := strings.ToLower(strings.TrimSpace(raw)); flag != "" {
			hostSet[flag] = true
		}
	}
	seen := make(map[string]bool)
	var missing []string
	for _, raw := range snapshotFeatures {
		flag := strings.ToLower(strings.TrimSpace(raw))
		if flag == "" || seen[flag] || !isUserSpaceISAFeature(flag) {
			continue
		}
		seen[flag] = true
		if !hostSet[flag] {
			missing = append(missing, flag)
		}
	}
	sort.Strings(missing)
	return missing
}

// CheckKernelVersion refuses a restore onto a kernel other than the captured
// one. Restores that had worked for over a year have broken on a kernel upgrade
// alone: criu#2636.
const CheckKernelVersion Check = "kernel-version"

// CheckKernelMinimum refuses a kernel too old to restore a modern glibc at all.
// glibc uses rseq, which needs 5.13 (criu#2229), and glibc 2.35 and newer
// segfault on restore below it (criu#2552).
const CheckKernelMinimum Check = "kernel-minimum"

const (
	minKernelMajor = 5
	minKernelMinor = 13
)

var kernelVersionCheck = check{
	name: CheckKernelVersion,
	gate: GatePreflight,
	compare: func(source, target Environment) []Mismatch {
		return mustMatch(source.KernelVersion, target.KernelVersion)
	},
}

var kernelMinimumCheck = check{
	name: CheckKernelMinimum,
	gate: GatePreflight,
	compare: func(_, target Environment) []Mismatch {
		major, minor, ok := parseKernelVersion(target.KernelVersion)
		if !ok || major > minKernelMajor || (major == minKernelMajor && minor >= minKernelMinor) {
			return nil
		}
		return []Mismatch{{
			Source: strconv.Itoa(minKernelMajor) + "." + strconv.Itoa(minKernelMinor) + " or newer",
			Target: target.KernelVersion,
		}}
	},
}

// parseKernelVersion reads the leading major.minor of a kernel release, which
// carries a distro suffix after it as in "5.15.0-1071-aws". A release it cannot
// read is unknown, which leaves the floor to the equality rule above.
func parseKernelVersion(version string) (major, minor int, ok bool) {
	fields := strings.SplitN(strings.TrimSpace(version), ".", 3)
	if len(fields) < 2 {
		return 0, 0, false
	}
	major, majorOK := leadingNumber(fields[0])
	minor, minorOK := leadingNumber(fields[1])
	return major, minor, majorOK && minorOK
}

// leadingNumber reads the digits a version field starts with, ignoring whatever
// a distro appended to them.
func leadingNumber(field string) (int, bool) {
	end := 0
	for end < len(field) && field[end] >= '0' && field[end] <= '9' {
		end++
	}
	if end == 0 {
		return 0, false
	}
	value, err := strconv.Atoi(field[:end])
	return value, err == nil
}

// CheckImageDigest refuses a restore into image content other than what was
// captured. The reference is not compared: the same content is reachable under
// more than one, and a rebuilt or moved tag is one reference over two contents.
const CheckImageDigest Check = "image-digest"

var imageDigestCheck = check{
	name: CheckImageDigest,
	gate: GateInspect,
	compare: func(source, target Environment) []Mismatch {
		return mustMatch(ImageDigest(source.ImageID), ImageDigest(target.ImageID))
	},
}

// CheckMemoryLimit refuses a restore into less memory than the checkpoint was
// captured with. Restoring faults the whole recorded address space back in, so a
// lower ceiling is not a slower restore but an OOM kill partway through one.
const CheckMemoryLimit Check = "memory-limit"

var memoryLimitCheck = check{
	name: CheckMemoryLimit,
	gate: GatePreflight,
	compare: func(source, target Environment) []Mismatch {
		return atLeastSource(source.MemoryLimit, target.MemoryLimit)
	},
}

// CheckCPULimit refuses a restore into less CPU than the checkpoint was captured
// with. Unlike memory, too little does not fail: the workload restores, reports
// success, and runs measurably slower forever, which is the worst outcome of the
// three because nothing says it happened.
const CheckCPULimit Check = "cpu-limit"

var cpuLimitCheck = check{
	name: CheckCPULimit,
	gate: GatePreflight,
	compare: func(source, target Environment) []Mismatch {
		return atLeastSource(source.CPULimit, target.CPULimit)
	},
}

// atLeastSource reports a mismatch when the target is given less than the
// checkpoint was captured with. A quantity absent or unreadable on either side is
// unknown - which is also how an unlimited pod reads, since a pod with no limit
// records none.
//
// It is deliberately blunt: a deployment that was genuinely over-provisioned and
// is being trimmed on purpose is refused too, and the escape hatch is the way
// out of that.
func atLeastSource(source, target string) []Mismatch {
	sourceQuantity, err := resource.ParseQuantity(source)
	if err != nil {
		return nil
	}
	targetQuantity, err := resource.ParseQuantity(target)
	if err != nil {
		return nil
	}
	if targetQuantity.Cmp(sourceQuantity) >= 0 {
		return nil
	}
	return []Mismatch{{Source: source, Target: target}}
}

// ImageDigest reduces a container status image ID to the digest inside it.
// Runtimes disagree on the wrapping - containerd reports a bare "sha256:...",
// others a scheme and a repository around it - and the artifact keeps whichever
// form it was given, so the two are only comparable after this.
//
// Exported so that what a checkpoint publishes is the same reduction this
// compares, rather than a second one that can disagree with it.
func ImageDigest(imageID string) string {
	value := strings.TrimSpace(imageID)
	if scheme := strings.Index(value, "://"); scheme >= 0 {
		value = value[scheme+len("://"):]
	}
	if at := strings.LastIndex(value, "@"); at >= 0 {
		value = value[at+1:]
	}
	parsed, err := digest.Parse(value)
	if err != nil {
		return ""
	}
	return parsed.String()
}

// CheckMount refuses a restore into a pod that is missing a path the checkpoint
// had mounted. CRIU was told to leave those mounts alone and expect them to be
// there; where one is absent, the restored process gets a working directory or a
// dataset that simply is not there, and finds out by failing later.
const CheckMount Check = "mount"

// criuHandledMounts are recorded as externalized but reconstructed by CRIU
// itself, so their absence from the target pod is not a missing volume.
var criuHandledMounts = map[string]bool{
	"/":        true,
	"/dev/shm": true,
}

var mountCheck = check{
	name: CheckMount,
	gate: GateInspect,
	compare: func(source, target Environment) []Mismatch {
		existing := make(map[string]bool, len(target.ExistingMountPaths))
		for _, path := range target.ExistingMountPaths {
			existing[path] = true
		}

		var mismatches []Mismatch
		for _, path := range source.ExternalizedMounts {
			if existing[path] || criuHandledMounts[path] {
				continue
			}
			mismatches = append(mismatches, Mismatch{Source: path, Target: "missing"})
		}
		return mismatches
	},
}

// CheckGPUModel refuses a restore onto a different GPU model. A CUDA checkpoint
// carries device state built for one architecture's memory layout and
// capabilities, and no amount of driver compatibility makes an A100 replay what
// an L4 was doing.
const CheckGPUModel Check = "gpu-model"

var gpuModelCheck = check{
	name: CheckGPUModel,
	gate: GateInspect,
	compare: func(source, target Environment) []Mismatch {
		sourceModels, sourceOK := gpuModels(source.GPUDevices)
		targetModels, targetOK := gpuModels(target.GPUDevices)
		if !sourceOK || !targetOK || sourceModels == targetModels {
			return nil
		}
		return []Mismatch{{Source: sourceModels, Target: targetModels}}
	},
}

// CheckGPUCount refuses a restore onto a different number of GPUs. A multi-GPU
// checkpoint holds one piece of device state per GPU with a rank each, and there
// is no meaning to be given to a rank that has nowhere to land - or to a GPU no
// rank was recorded for.
//
// A target discovery read as having no GPUs is that same refusal. A target with
// no GPU stack to read does not reach here at all: discovery fails first and the
// restore carries that error instead.
const CheckGPUCount Check = "gpu-count"

var gpuCountCheck = check{
	name: CheckGPUCount,
	gate: GateInspect,
	compare: func(source, target Environment) []Mismatch {
		sourceCount := len(source.GPUDevices)
		targetCount := len(target.GPUDevices)
		if sourceCount == 0 || sourceCount == targetCount {
			return nil
		}
		return []Mismatch{{
			Source: strconv.Itoa(sourceCount),
			Target: strconv.Itoa(targetCount),
		}}
	},
}

// CheckMIGSlice refuses a MIG slice at capture and at restore alike, because
// Snapshot supports whole GPUs only. It sits outside the policy table: it
// compares nothing against the other side, and it has to run ahead of GPU
// discovery, which fails on a slice under DRA and reports its parent card
// everywhere else.
const CheckMIGSlice Check = "mig-slice"

// CheckDriverVersion refuses a restore on a driver build other than the captured
// one. Build granularity is not caution for its own sake: upstream reproduces a
// restore failure between 560.35.03 and 560.35.05.
const CheckDriverVersion Check = "driver-version"

// CheckDriverMinimum refuses a driver older than CUDA checkpoint and restore is
// supported on at all.
const CheckDriverMinimum Check = "driver-minimum"

// MinDriverMajor is the minimum NVIDIA driver major release supported by GKE
// Hibernaut for both capture and restore (R580+).
const MinDriverMajor = 580

const minDriverMajor = MinDriverMajor

// CheckMinimumDriverVersion verifies that a non-empty NVIDIA driver version
// string meets the R580+ floor at capture or restore preflight time.
func CheckMinimumDriverVersion(driverVersion string) error {
	trimmed := strings.TrimSpace(driverVersion)
	if trimmed == "" {
		return nil
	}
	major, ok := leadingNumber(trimmed)
	if !ok || major >= MinDriverMajor {
		return nil
	}
	return NewIncompatibleError(GateInspect, []Mismatch{{
		Check:  CheckDriverMinimum,
		Source: strconv.Itoa(MinDriverMajor) + " or newer",
		Target: trimmed,
	}})
}

var driverVersionCheck = check{
	name: CheckDriverVersion,
	gate: GateInspect,
	compare: func(source, target Environment) []Mismatch {
		return mustMatch(source.DriverVersion, target.DriverVersion)
	},
}

var driverMinimumCheck = check{
	name: CheckDriverMinimum,
	gate: GateInspect,
	compare: func(_, target Environment) []Mismatch {
		major, ok := leadingNumber(target.DriverVersion)
		if !ok || major >= minDriverMajor {
			return nil
		}
		return []Mismatch{{
			Source: strconv.Itoa(minDriverMajor) + " or newer",
			Target: target.DriverVersion,
		}}
	},
}

// gpuModels builds a stable model summary: sorting ignores allocation order,
// while "xN" preserves how many GPUs have each name. ProductName comes from
// nvidia-smi --query-gpu=name, documented as the GPU's official product name:
// https://docs.nvidia.com/deploy/nvidia-smi/index.html#product-name
//
// It returns unknown if any GPU has no name because partial data cannot prove
// that the source and target models differ.
func gpuModels(devices []GPUDevice) (string, bool) {
	if len(devices) == 0 {
		return "", false
	}
	counts := make(map[string]int, len(devices))
	for _, device := range devices {
		model := strings.TrimSpace(device.ProductName)
		if model == "" {
			return "", false
		}
		counts[model]++
	}

	models := make([]string, 0, len(counts))
	for model := range counts {
		models = append(models, model)
	}
	sort.Strings(models)
	for i, model := range models {
		models[i] = model + " x" + strconv.Itoa(counts[model])
	}
	return strings.Join(models, ", "), true
}

// mustMatch reports a mismatch unless the two values are identical. A value
// absent on either side is unknown, and an unknown value never refuses a restore:
// a checkpoint captured before it was ever recorded has to stay restorable.
func mustMatch(source, target string) []Mismatch {
	if source == "" || target == "" || source == target {
		return nil
	}
	return []Mismatch{{Source: source, Target: target}}
}
