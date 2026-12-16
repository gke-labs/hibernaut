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
	"slices"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	"github.com/gke-labs/hibernaut/pkg/internalauth"
)

func TestRuntimeClassAllowlistAndParsing(t *testing.T) {
	allowed, suspicious := ParseAllowedRuntimeClasses(" custom-runc, gvisor , runsc, kata-qemu, firecracker-vmm, custom-runc, alt-runc ")
	wantAllowed := []string{"custom-runc", "gvisor", "runsc", "kata-qemu", "firecracker-vmm", "alt-runc"}
	if !slices.Equal(allowed, wantAllowed) {
		t.Fatalf("allowed mismatch: got %v, want %v", allowed, wantAllowed)
	}
	wantSuspicious := []string{"gvisor", "runsc", "kata-qemu", "firecracker-vmm"}
	if !slices.Equal(suspicious, wantSuspicious) {
		t.Fatalf("suspicious mismatch: got %v, want %v", suspicious, wantSuspicious)
	}

	if a, s := ParseAllowedRuntimeClasses("   , \n\t "); len(a) != 0 || len(s) != 0 {
		t.Fatalf("expected empty parsed slices, got allowed=%v suspicious=%v", a, s)
	}

	// Default allowlist allows only nil, "", and exact "runc"; excludes "nvidia".
	for _, tc := range []struct {
		name   string
		rc     *string
		extra  []string
		wantOK bool
		custom bool
	}{
		{name: "nil_default", rc: nil, wantOK: true},
		{name: "empty_default", rc: ptr.To(""), wantOK: true},
		{name: "runc_default", rc: ptr.To("runc"), wantOK: true},
		{name: "nvidia_denied_by_default", rc: ptr.To("nvidia"), wantOK: false},
		{name: "gvisor_denied_by_default", rc: ptr.To("gvisor"), wantOK: false},
		{name: "kata_denied_by_default", rc: ptr.To("kata"), wantOK: false},
		{name: "runc_case_sensitive", rc: ptr.To("RunC"), wantOK: false},
		{name: "runc_with_extra_not_custom", rc: ptr.To("runc"), extra: []string{"custom-runc"}, wantOK: true, custom: false},
		{name: "custom_opt_in_allowed", rc: ptr.To("custom-runc"), extra: []string{"custom-runc"}, wantOK: true, custom: true},
		{name: "nvidia_opt_in_allowed", rc: ptr.To("nvidia"), extra: []string{"nvidia"}, wantOK: true, custom: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := IsRuntimeClassAllowed(tc.rc, tc.extra); got != tc.wantOK {
				t.Fatalf("IsRuntimeClassAllowed=%v, want %v", got, tc.wantOK)
			}
			if got := IsCustomAllowedRuntimeClass(tc.rc, tc.extra); got != tc.custom {
				t.Fatalf("IsCustomAllowedRuntimeClass=%v, want %v", got, tc.custom)
			}
			pod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: "p", Namespace: "default"},
				Spec:       corev1.PodSpec{RuntimeClassName: tc.rc},
			}
			unsup, reason := PodHasUnsupportedRuntimeClass(pod, tc.extra)
			if unsup == tc.wantOK {
				t.Fatalf("PodHasUnsupportedRuntimeClass=%v (reason=%q), want %v", unsup, reason, !tc.wantOK)
			}
		})
	}
}

func TestComputePodSecurityFingerprint(t *testing.T) {
	if got := ComputePodSecurityFingerprint(nil); got != "" {
		t.Fatalf("expected empty fingerprint for nil spec, got %q", got)
	}
	base := &corev1.PodSpec{
		RuntimeClassName: ptr.To("runc"),
		HostUsers:        ptr.To(true),
		SecurityContext: &corev1.PodSecurityContext{
			RunAsUser:    ptr.To(int64(1000)),
			RunAsGroup:   ptr.To(int64(2000)),
			RunAsNonRoot: ptr.To(true),
		},
		Containers: []corev1.Container{{
			Name: "main",
			SecurityContext: &corev1.SecurityContext{
				RunAsUser:                ptr.To(int64(1000)),
				RunAsGroup:               ptr.To(int64(2000)),
				RunAsNonRoot:             ptr.To(true),
				Privileged:               ptr.To(false),
				AllowPrivilegeEscalation: ptr.To(false),
				Capabilities:             &corev1.Capabilities{Add: []corev1.Capability{"net_bind_service", "SYS_PTRACE", "NET_BIND_SERVICE"}},
				ProcMount:                ptr.To(corev1.DefaultProcMount),
			},
		}},
	}
	baseFP := ComputePodSecurityFingerprint(base)
	if len(baseFP) != 64 {
		t.Fatalf("expected 64-hex SHA-256 fingerprint, got %q", baseFP)
	}

	// Reordered / duplicated / different-case capabilities and whitespace-padded runtimeClassName match.
	same := base.DeepCopy()
	same.RuntimeClassName = ptr.To("  runc ")
	same.Containers[0].SecurityContext.Capabilities.Add = []corev1.Capability{"sys_ptrace", "NET_BIND_SERVICE"}
	// Warn-only seccomp/AppArmor/SELinux changes must NOT alter the enforced fingerprint.
	same.SecurityContext.SeccompProfile = &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeUnconfined}
	same.SecurityContext.AppArmorProfile = &corev1.AppArmorProfile{Type: corev1.AppArmorProfileTypeRuntimeDefault}
	same.SecurityContext.SELinuxOptions = &corev1.SELinuxOptions{Level: "s0:c1,c2"}
	same.Containers[0].SecurityContext.SeccompProfile = &corev1.SeccompProfile{
		Type:             corev1.SeccompProfileTypeLocalhost,
		LocalhostProfile: ptr.To("profiles/custom.json"),
	}
	if got := ComputePodSecurityFingerprint(same); got != baseFP {
		t.Fatalf("expected identical fingerprint for normalized/advisory-only change, got %s vs %s", got, baseFP)
	}

	// Default-equivalent hostUsers (nil == true) and procMount (nil/empty == Default) match.
	defaultEquiv := base.DeepCopy()
	defaultEquiv.HostUsers = nil
	defaultEquiv.Containers[0].SecurityContext.ProcMount = nil
	if got := ComputePodSecurityFingerprint(defaultEquiv); got != baseFP {
		t.Fatalf("expected nil hostUsers and nil procMount to match true/Default, got %s vs %s", got, baseFP)
	}
	emptyProcMount := corev1.ProcMountType("")
	defaultEquiv.Containers[0].SecurityContext.ProcMount = &emptyProcMount
	if got := ComputePodSecurityFingerprint(defaultEquiv); got != baseFP {
		t.Fatalf("expected empty procMount to match Default, got %s vs %s", got, baseFP)
	}

	// Whitespace-only capabilities.add canonicalizes identically to nil capabilities.add.
	nilCaps := base.DeepCopy()
	nilCaps.Containers[0].SecurityContext.Capabilities.Add = nil
	wsCaps := base.DeepCopy()
	wsCaps.Containers[0].SecurityContext.Capabilities.Add = []corev1.Capability{"  ", ""}
	if gotWS, gotNil := ComputePodSecurityFingerprint(wsCaps), ComputePodSecurityFingerprint(nilCaps); gotWS != gotNil {
		t.Fatalf("expected whitespace-only capabilities.add to match nil, got %s vs %s", gotWS, gotNil)
	}

	// Each enforced field must alter the fingerprint.
	mutations := []struct {
		name string
		mod  func(*corev1.PodSpec)
	}{
		{"runtimeClassName", func(s *corev1.PodSpec) { s.RuntimeClassName = nil }},
		{"hostUsers", func(s *corev1.PodSpec) { s.HostUsers = ptr.To(false) }},
		{"pod_runAsUser", func(s *corev1.PodSpec) { s.SecurityContext.RunAsUser = ptr.To(int64(1001)) }},
		{"pod_runAsGroup", func(s *corev1.PodSpec) { s.SecurityContext.RunAsGroup = ptr.To(int64(2001)) }},
		{"pod_runAsNonRoot", func(s *corev1.PodSpec) { s.SecurityContext.RunAsNonRoot = ptr.To(false) }},
		{"ctr_runAsUser", func(s *corev1.PodSpec) { s.Containers[0].SecurityContext.RunAsUser = nil }},
		{"ctr_runAsGroup", func(s *corev1.PodSpec) { s.Containers[0].SecurityContext.RunAsGroup = ptr.To(int64(0)) }},
		{"ctr_runAsNonRoot", func(s *corev1.PodSpec) { s.Containers[0].SecurityContext.RunAsNonRoot = nil }},
		{"ctr_privileged", func(s *corev1.PodSpec) { s.Containers[0].SecurityContext.Privileged = ptr.To(true) }},
		{"ctr_allowPrivEsc", func(s *corev1.PodSpec) { s.Containers[0].SecurityContext.AllowPrivilegeEscalation = ptr.To(true) }},
		{"ctr_caps_add", func(s *corev1.PodSpec) {
			s.Containers[0].SecurityContext.Capabilities.Add = []corev1.Capability{"SYS_ADMIN"}
		}},
		{"ctr_caps_empty", func(s *corev1.PodSpec) { s.Containers[0].SecurityContext.Capabilities.Add = nil }},
		{"ctr_caps_drop", func(s *corev1.PodSpec) {
			s.Containers[0].SecurityContext.Capabilities.Drop = []corev1.Capability{"ALL"}
		}},
		{"pod_fsGroup", func(s *corev1.PodSpec) { s.SecurityContext.FSGroup = ptr.To(int64(1000)) }},
		{"pod_supplementalGroups", func(s *corev1.PodSpec) { s.SecurityContext.SupplementalGroups = []int64{1000} }},
		{"ctr_procMount", func(s *corev1.PodSpec) { s.Containers[0].SecurityContext.ProcMount = ptr.To(corev1.UnmaskedProcMount) }},
	}
	for _, tc := range mutations {
		t.Run(tc.name, func(t *testing.T) {
			mut := base.DeepCopy()
			tc.mod(mut)
			if got := ComputePodSecurityFingerprint(mut); got == baseFP {
				t.Fatalf("expected fingerprint to change when mutating %s", tc.name)
			}
		})
	}
}

func TestComputePodSecurityFingerprintDropFSAndSupplementalGroups(t *testing.T) {
	newSpec := func(fsGroup *int64, supp []int64, add, drop []corev1.Capability) *corev1.PodSpec {
		return &corev1.PodSpec{
			SecurityContext: &corev1.PodSecurityContext{
				FSGroup:            fsGroup,
				SupplementalGroups: supp,
			},
			Containers: []corev1.Container{{
				Name: "main",
				SecurityContext: &corev1.SecurityContext{
					Capabilities: &corev1.Capabilities{
						Add:  add,
						Drop: drop,
					},
				},
			}},
		}
	}

	cases := []struct {
		name      string
		a, b      *corev1.PodSpec
		wantEqual bool
	}{
		{
			name:      "drop_ALL_vs_unset_differs",
			a:         newSpec(nil, nil, nil, []corev1.Capability{"ALL"}),
			b:         newSpec(nil, nil, nil, nil),
			wantEqual: false,
		},
		{
			name:      "drop_with_ALL_collapses_to_ALL",
			a:         newSpec(nil, nil, nil, []corev1.Capability{"NET_RAW", "ALL"}),
			b:         newSpec(nil, nil, nil, []corev1.Capability{"ALL"}),
			wantEqual: true,
		},
		{
			name:      "drop_lowercase_all_equals_ALL",
			a:         newSpec(nil, nil, nil, []corev1.Capability{"all"}),
			b:         newSpec(nil, nil, nil, []corev1.Capability{"ALL"}),
			wantEqual: true,
		},
		{
			name:      "drop_trimmed_all_with_extra_equals_ALL",
			a:         newSpec(nil, nil, nil, []corev1.Capability{"NET_RAW", "  all ", "SYS_CHROOT"}),
			b:         newSpec(nil, nil, nil, []corev1.Capability{"ALL"}),
			wantEqual: true,
		},
		{
			name:      "add_with_ALL_does_not_collapse",
			a:         newSpec(nil, nil, []corev1.Capability{"NET_RAW", "ALL"}, nil),
			b:         newSpec(nil, nil, []corev1.Capability{"ALL"}, nil),
			wantEqual: false,
		},
		{
			name:      "drop_sorted_deduped_case_folded",
			a:         newSpec(nil, nil, nil, []corev1.Capability{"NET_RAW", "SYS_CHROOT"}),
			b:         newSpec(nil, nil, nil, []corev1.Capability{"sys_chroot", "NET_RAW", "NET_RAW"}),
			wantEqual: true,
		},
		{
			name:      "drop_empty_equals_nil",
			a:         newSpec(nil, nil, nil, []corev1.Capability{}),
			b:         newSpec(nil, nil, nil, nil),
			wantEqual: true,
		},
		{
			name:      "drop_whitespace_equals_nil",
			a:         newSpec(nil, nil, nil, []corev1.Capability{"  ", ""}),
			b:         newSpec(nil, nil, nil, nil),
			wantEqual: true,
		},
		{
			name:      "supplementalGroups_sorted_and_deduped",
			a:         newSpec(nil, []int64{2000, 1000, 2000}, nil, nil),
			b:         newSpec(nil, []int64{1000, 2000}, nil, nil),
			wantEqual: true,
		},
		{
			name:      "supplementalGroups_heap_path_over_8_entries",
			a:         newSpec(nil, []int64{9, 3, 7, 1, 5, 8, 2, 6, 4, 3}, nil, nil),
			b:         newSpec(nil, []int64{1, 2, 3, 4, 5, 6, 7, 8, 9}, nil, nil),
			wantEqual: true,
		},
		{
			name:      "supplementalGroups_empty_equals_nil",
			a:         newSpec(nil, []int64{}, nil, nil),
			b:         newSpec(nil, nil, nil, nil),
			wantEqual: true,
		},
		{
			name:      "supplementalGroups_set_differs_from_nil",
			a:         newSpec(nil, []int64{1000}, nil, nil),
			b:         newSpec(nil, nil, nil, nil),
			wantEqual: false,
		},
		{
			name:      "fsGroup_1000_differs_from_nil",
			a:         newSpec(ptr.To(int64(1000)), nil, nil, nil),
			b:         newSpec(nil, nil, nil, nil),
			wantEqual: false,
		},
		{
			name:      "fsGroup_1000_differs_from_2000",
			a:         newSpec(ptr.To(int64(1000)), nil, nil, nil),
			b:         newSpec(ptr.To(int64(2000)), nil, nil, nil),
			wantEqual: false,
		},
		{
			name:      "fsGroup_2000_differs_from_nil",
			a:         newSpec(ptr.To(int64(2000)), nil, nil, nil),
			b:         newSpec(nil, nil, nil, nil),
			wantEqual: false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gotA := ComputePodSecurityFingerprint(tc.a)
			gotB := ComputePodSecurityFingerprint(tc.b)
			if (gotA == gotB) != tc.wantEqual {
				t.Fatalf("fp(a)==fp(b) is %v, want %v (a=%s b=%s)", gotA == gotB, tc.wantEqual, gotA, gotB)
			}
		})
	}

	// Ensure ComputePodSecurityFingerprint does not mutate caller-owned SupplementalGroups.
	orig := []int64{3000, 1000, 2000}
	spec := newSpec(nil, orig, nil, nil)
	_ = ComputePodSecurityFingerprint(spec)
	if !slices.Equal(orig, []int64{3000, 1000, 2000}) {
		t.Fatalf("caller SupplementalGroups slice was mutated: %v", orig)
	}
}

func TestCanonicalizeSeccompAndAdvisoryDiff(t *testing.T) {
	for _, sp := range []*corev1.SeccompProfile{
		nil,
		{},
		{Type: corev1.SeccompProfileTypeRuntimeDefault},
		{Type: corev1.SeccompProfileTypeLocalhost, LocalhostProfile: ptr.To(internalauth.SeccompProfileRelPath)},
	} {
		if got := CanonicalizeSeccompProfile(sp); got != "default" {
			t.Fatalf("CanonicalizeSeccompProfile(%+v)=%q, want default", sp, got)
		}
	}
	custom := &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeLocalhost, LocalhostProfile: ptr.To("profiles/other.json")}
	if got := CanonicalizeSeccompProfile(custom); got != "Localhost:profiles/other.json" {
		t.Fatalf("unexpected custom seccomp canonicalization: %q", got)
	}

	s1 := &corev1.PodSpec{
		SecurityContext: &corev1.PodSecurityContext{
			SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
		},
	}
	s2 := &corev1.PodSpec{
		SecurityContext: &corev1.PodSecurityContext{
			SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeLocalhost, LocalhostProfile: ptr.To(internalauth.SeccompProfileRelPath)},
		},
	}
	if diffs := DiffSecurityAdvisoryStrings(FormatSecurityAdvisoryProfiles(s1), FormatSecurityAdvisoryProfiles(s2)); len(diffs) != 0 {
		t.Fatalf("expected no advisory diff for Hibernaut seccomp vs RuntimeDefault, got %v", diffs)
	}

	s3 := &corev1.PodSpec{
		SecurityContext: &corev1.PodSecurityContext{
			SeccompProfile:  &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeUnconfined},
			AppArmorProfile: &corev1.AppArmorProfile{Type: corev1.AppArmorProfileTypeLocalhost, LocalhostProfile: ptr.To("my-aa")},
			SELinuxOptions:  &corev1.SELinuxOptions{Type: "container_t"},
		},
	}
	diffs := DiffSecurityAdvisoryStrings(FormatSecurityAdvisoryProfiles(s1), FormatSecurityAdvisoryProfiles(s3))
	if len(diffs) != 3 {
		t.Fatalf("expected 3 advisory diffs (seccomp, apparmor, selinux), got %v", diffs)
	}
}
