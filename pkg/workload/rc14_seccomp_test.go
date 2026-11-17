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
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/utils/ptr"
)

func TestRC14CustomLocalhostSeccompBypass(t *testing.T) {
	t.Run("custom pod-level Localhost seccomp bypasses Hibernaut", func(t *testing.T) {
		pod := &corev1.Pod{
			Spec: corev1.PodSpec{
				SecurityContext: &corev1.PodSecurityContext{
					SeccompProfile: &corev1.SeccompProfile{
						Type:             corev1.SeccompProfileTypeLocalhost,
						LocalhostProfile: ptr.To("profiles/tenant-hardened.json"),
					},
				},
				Containers: []corev1.Container{{Name: "trainer", Image: "pytorch:2.5"}},
			},
		}
		bypass, reason := PodRequiresSecurityBypass(pod)
		if !bypass || !strings.Contains(reason, "profiles/tenant-hardened.json") {
			t.Fatalf("expected bypass=true mentioning custom localhostProfile, got bypass=%v reason=%q", bypass, reason)
		}
	})

	t.Run("custom container and initContainer Localhost seccomp bypasses Hibernaut", func(t *testing.T) {
		pod := &corev1.Pod{
			Spec: corev1.PodSpec{
				InitContainers: []corev1.Container{{
					Name:  "sidecar",
					Image: "envoy:1.31",
					SecurityContext: &corev1.SecurityContext{
						SeccompProfile: &corev1.SeccompProfile{
							Type:             corev1.SeccompProfileTypeLocalhost,
							LocalhostProfile: ptr.To("profiles/custom-envoy.json"),
						},
					},
				}},
				Containers: []corev1.Container{{Name: "trainer", Image: "pytorch:2.5"}},
			},
		}
		bypass, reason := PodRequiresSecurityBypass(pod)
		if !bypass || !strings.Contains(reason, "profiles/custom-envoy.json") {
			t.Fatalf("expected bypass=true for initContainer custom localhostProfile, got bypass=%v reason=%q", bypass, reason)
		}
	})

	t.Run("Hibernaut-managed Localhost seccomp profiles are allowed", func(t *testing.T) {
		for _, prof := range []string{
			"profiles/hibernaut-runtime-default.json",
			"profiles/block-iouring.json",
			"profiles/criu-seccomp.json",
		} {
			pod := &corev1.Pod{
				Spec: corev1.PodSpec{
					SecurityContext: &corev1.PodSecurityContext{
						SeccompProfile: &corev1.SeccompProfile{
							Type:             corev1.SeccompProfileTypeLocalhost,
							LocalhostProfile: ptr.To(prof),
						},
					},
					Containers: []corev1.Container{{
						Name:  "trainer",
						Image: "pytorch:2.5",
						SecurityContext: &corev1.SecurityContext{
							SeccompProfile: &corev1.SeccompProfile{
								Type:             corev1.SeccompProfileTypeLocalhost,
								LocalhostProfile: ptr.To(prof),
							},
						},
					}},
				},
			}
			if bypass, reason := PodRequiresSecurityBypass(pod); bypass {
				t.Fatalf("expected Hibernaut profile %q to be allowed, got bypass=true (%s)", prof, reason)
			}
		}
	})
}
