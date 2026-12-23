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

package workload

import (
	"crypto/sha256"
	"encoding/hex"
	"hash"
	"slices"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"

	"github.com/gke-labs/hibernaut/pkg/internalauth"
)

const securityFingerprintVersion = "v1"

// ComputePodSecurityFingerprint returns a deterministic SHA-256 hex digest over
// security-relevant fields omitted by ComputePodSpecFingerprint: normalized
// runtimeClassName, hostUsers, Pod runAsUser, runAsGroup, runAsNonRoot,
// fsGroup, and sorted supplementalGroups, plus containers[0] runAsUser,
// runAsGroup, runAsNonRoot, privileged, allowPrivilegeEscalation, sorted
// capabilities.add and capabilities.drop (canonicalizing any drop list
// containing ALL to ["ALL"]), and procMount.
//
// Seccomp, AppArmor, and SELinux profiles are intentionally excluded from this
// enforced digest and handled as warn-only via FormatSecurityAdvisoryProfiles.
func ComputePodSecurityFingerprint(spec *corev1.PodSpec) string {
	if spec == nil {
		return ""
	}
	var numBuf [32]byte
	h := sha256.New()
	writeTag := func(k string) {
		_, _ = h.Write([]byte(k))
	}
	writeLenStr := func(s string) {
		b := strconv.AppendInt(numBuf[:0], int64(len(s)), 10)
		b = append(b, ':')
		_, _ = h.Write(b)
		if len(s) > 0 {
			_, _ = h.Write([]byte(s))
		}
		_, _ = h.Write([]byte{'|'})
	}
	writeOptBool := func(h hash.Hash, v *bool) {
		if v == nil {
			_, _ = h.Write([]byte("unset|"))
			return
		}
		if *v {
			_, _ = h.Write([]byte("true|"))
			return
		}
		_, _ = h.Write([]byte("false|"))
	}
	writeOptInt64 := func(h hash.Hash, v *int64) {
		if v == nil {
			_, _ = h.Write([]byte("unset|"))
			return
		}
		b := strconv.AppendInt(numBuf[:0], *v, 10)
		b = append(b, '|')
		_, _ = h.Write(b)
	}

	rc := ""
	if spec.RuntimeClassName != nil {
		rc = strings.TrimSpace(*spec.RuntimeClassName)
	}
	writeTag(securityFingerprintVersion + "|rc=")
	writeLenStr(rc)
	writeTag("hu=")
	// Kubernetes defaults spec.hostUsers to true when unset; canonicalize nil -> true.
	if spec.HostUsers == nil || *spec.HostUsers {
		writeTag("true|")
	} else {
		writeTag("false|")
	}

	var podUID, podGID, podFSGroup *int64
	var podNonRoot *bool
	var rawSuppGroups []int64
	if spec.SecurityContext != nil {
		podUID = spec.SecurityContext.RunAsUser
		podGID = spec.SecurityContext.RunAsGroup
		podNonRoot = spec.SecurityContext.RunAsNonRoot
		podFSGroup = spec.SecurityContext.FSGroup
		rawSuppGroups = spec.SecurityContext.SupplementalGroups
	}
	writeTag("puid=")
	writeOptInt64(h, podUID)
	writeTag("pgid=")
	writeOptInt64(h, podGID)
	writeTag("pnr=")
	writeOptBool(h, podNonRoot)
	writeTag("pfg=")
	writeOptInt64(h, podFSGroup)
	writeTag("psg=")
	if len(rawSuppGroups) == 0 {
		writeTag("0|")
	} else {
		var stackGroups [8]int64
		var groups []int64
		if len(rawSuppGroups) <= len(stackGroups) {
			groups = append(stackGroups[:0], rawSuppGroups...)
		} else {
			groups = slices.Clone(rawSuppGroups)
		}
		slices.Sort(groups)
		groups = slices.Compact(groups)
		b := strconv.AppendInt(numBuf[:0], int64(len(groups)), 10)
		b = append(b, ':')
		_, _ = h.Write(b)
		for _, g := range groups {
			b = strconv.AppendInt(numBuf[:0], g, 10)
			b = append(b, '|')
			_, _ = h.Write(b)
		}
	}

	var cUID, cGID *int64
	var cNonRoot, cPriv, cAPE *bool
	var rawAddCaps, rawDropCaps []corev1.Capability
	var procMount string
	if len(spec.Containers) > 0 && spec.Containers[0].SecurityContext != nil {
		sc := spec.Containers[0].SecurityContext
		cUID = sc.RunAsUser
		cGID = sc.RunAsGroup
		cNonRoot = sc.RunAsNonRoot
		cPriv = sc.Privileged
		cAPE = sc.AllowPrivilegeEscalation
		if sc.Capabilities != nil {
			rawAddCaps = sc.Capabilities.Add
			rawDropCaps = sc.Capabilities.Drop
		}
		if sc.ProcMount != nil {
			procMount = strings.TrimSpace(string(*sc.ProcMount))
		}
	}
	writeTag("cuid=")
	writeOptInt64(h, cUID)
	writeTag("cgid=")
	writeOptInt64(h, cGID)
	writeTag("cnr=")
	writeOptBool(h, cNonRoot)
	writeTag("cpriv=")
	writeOptBool(h, cPriv)
	writeTag("cape=")
	writeOptBool(h, cAPE)

	writeCaps := func(rawCaps []corev1.Capability, collapseAll bool) {
		var stackCaps [8]string
		var caps []string
		if len(rawCaps) > 0 {
			if len(rawCaps) <= len(stackCaps) {
				caps = stackCaps[:0]
			} else {
				caps = make([]string, 0, len(rawCaps))
			}
			for _, capVal := range rawCaps {
				norm := strings.ToUpper(strings.TrimSpace(string(capVal)))
				if norm == "" {
					continue
				}
				if collapseAll && norm == "ALL" {
					caps = append(caps[:0], "ALL")
					break
				}
				caps = append(caps, norm)
			}
		}
		if len(caps) == 0 {
			writeTag("0|")
			return
		}
		slices.Sort(caps)
		caps = slices.Compact(caps)
		b := strconv.AppendInt(numBuf[:0], int64(len(caps)), 10)
		b = append(b, ':')
		_, _ = h.Write(b)
		for _, capVal := range caps {
			writeLenStr(capVal)
		}
	}
	writeTag("cadd=")
	writeCaps(rawAddCaps, false)
	writeTag("cdrop=")
	writeCaps(rawDropCaps, true)

	writeTag("pm=")
	// Kubernetes defaults securityContext.procMount to Default when unset; canonicalize empty -> Default.
	if procMount == "" {
		procMount = string(corev1.DefaultProcMount)
	}
	writeLenStr(procMount)

	var sum [sha256.Size]byte
	return hex.EncodeToString(h.Sum(sum[:0]))
}

// CanonicalizeSeccompProfile normalizes unset, RuntimeDefault, and the
// Hibernaut-managed localhost seccomp profile to "default" so webhook seccomp
// rewriting between pre- and post-mutation Specs does not trigger drift warnings.
func CanonicalizeSeccompProfile(sp *corev1.SeccompProfile) string {
	if sp == nil || sp.Type == "" || sp.Type == corev1.SeccompProfileTypeRuntimeDefault {
		return "default"
	}
	if sp.Type == corev1.SeccompProfileTypeLocalhost {
		lp := ""
		if sp.LocalhostProfile != nil {
			lp = strings.TrimSpace(*sp.LocalhostProfile)
		}
		if lp == "" || lp == internalauth.SeccompProfileRelPath {
			return "default"
		}
		return string(corev1.SeccompProfileTypeLocalhost) + ":" + lp
	}
	return strings.TrimSpace(string(sp.Type))
}

func formatAppArmorProfile(ap *corev1.AppArmorProfile) string {
	if ap == nil || ap.Type == "" {
		return "unset"
	}
	if ap.Type == corev1.AppArmorProfileTypeLocalhost && ap.LocalhostProfile != nil && strings.TrimSpace(*ap.LocalhostProfile) != "" {
		return string(ap.Type) + ":" + strings.TrimSpace(*ap.LocalhostProfile)
	}
	return strings.TrimSpace(string(ap.Type))
}

func formatSELinuxOptions(se *corev1.SELinuxOptions) string {
	if se == nil {
		return "unset"
	}
	u := strings.TrimSpace(se.User)
	r := strings.TrimSpace(se.Role)
	t := strings.TrimSpace(se.Type)
	l := strings.TrimSpace(se.Level)
	if u == "" && r == "" && t == "" && l == "" {
		return "unset"
	}
	return u + "/" + r + "/" + t + "/" + l
}

// FormatSecurityAdvisoryProfiles encodes the warn-only Pod and containers[0]
// seccomp, AppArmor, and SELinux profiles into a compact canonical string.
func FormatSecurityAdvisoryProfiles(spec *corev1.PodSpec) string {
	if spec == nil {
		return ""
	}
	var podSec *corev1.SeccompProfile
	var podAA *corev1.AppArmorProfile
	var podSE *corev1.SELinuxOptions
	if spec.SecurityContext != nil {
		podSec = spec.SecurityContext.SeccompProfile
		podAA = spec.SecurityContext.AppArmorProfile
		podSE = spec.SecurityContext.SELinuxOptions
	}
	var cSec *corev1.SeccompProfile
	var cAA *corev1.AppArmorProfile
	var cSE *corev1.SELinuxOptions
	if len(spec.Containers) > 0 && spec.Containers[0].SecurityContext != nil {
		cSec = spec.Containers[0].SecurityContext.SeccompProfile
		cAA = spec.Containers[0].SecurityContext.AppArmorProfile
		cSE = spec.Containers[0].SecurityContext.SELinuxOptions
	}
	var b strings.Builder
	b.Grow(96)
	b.WriteString("pod.seccomp=")
	b.WriteString(CanonicalizeSeccompProfile(podSec))
	b.WriteString(";ctr.seccomp=")
	b.WriteString(CanonicalizeSeccompProfile(cSec))
	b.WriteString(";pod.apparmor=")
	b.WriteString(formatAppArmorProfile(podAA))
	b.WriteString(";ctr.apparmor=")
	b.WriteString(formatAppArmorProfile(cAA))
	b.WriteString(";pod.selinux=")
	b.WriteString(formatSELinuxOptions(podSE))
	b.WriteString(";ctr.selinux=")
	b.WriteString(formatSELinuxOptions(cSE))
	return b.String()
}

// DiffSecurityAdvisoryStrings compares two strings produced by
// FormatSecurityAdvisoryProfiles and returns human-readable field diffs.
func DiffSecurityAdvisoryStrings(source, target string) []string {
	source = strings.TrimSpace(source)
	target = strings.TrimSpace(target)
	if source == "" || target == "" || source == target {
		return nil
	}
	srcParts := strings.Split(source, ";")
	dstParts := strings.Split(target, ";")
	if len(srcParts) != len(dstParts) {
		return []string{"profiles(" + source + " -> " + target + ")"}
	}
	var diffs []string
	for i := range srcParts {
		if srcParts[i] != dstParts[i] {
			sk, sv, sok := strings.Cut(srcParts[i], "=")
			_, dv, dok := strings.Cut(dstParts[i], "=")
			if sok && dok {
				diffs = append(diffs, sk+"("+sv+" -> "+dv+")")
			} else {
				diffs = append(diffs, srcParts[i]+" -> "+dstParts[i])
			}
		}
	}
	return diffs
}
