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

package runtime

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestCheckFreezeCgroupSafeRefusesSelfAndAncestors(t *testing.T) {
	origSelfPath := selfCgroupFilePath
	t.Cleanup(func() { selfCgroupFilePath = origSelfPath })

	fakeSelf := filepath.Join(t.TempDir(), "self-cgroup")
	const agentCg = "/kubepods.slice/kubepods-burstable.slice/kubepods-burstable-podagent.slice/cri-containerd-agent.scope"
	if err := os.WriteFile(fakeSelf, []byte("0::"+agentCg+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	selfCgroupFilePath = fakeSelf

	cgBase := filepath.Join(t.TempDir(), "cgroup")

	refused := []struct {
		name string
		rel  string
		dir  string
	}{
		{
			name: "root cgroup",
			rel:  "/",
			dir:  cgBase,
		},
		{
			name: "top-level kubepods ancestor",
			rel:  "/kubepods.slice",
			dir:  filepath.Join(cgBase, "kubepods.slice"),
		},
		{
			name: "burstable QoS ancestor",
			rel:  "/kubepods.slice/kubepods-burstable.slice",
			dir:  filepath.Join(cgBase, "kubepods.slice/kubepods-burstable.slice"),
		},
		{
			name: "agent pod slice ancestor",
			rel:  "/kubepods.slice/kubepods-burstable.slice/kubepods-burstable-podagent.slice",
			dir:  filepath.Join(cgBase, "kubepods.slice/kubepods-burstable.slice/kubepods-burstable-podagent.slice"),
		},
		{
			name: "exact agent container cgroup",
			rel:  agentCg,
			dir:  filepath.Join(cgBase, agentCg),
		},
	}

	for _, tc := range refused {
		t.Run("refuse_"+tc.name, func(t *testing.T) {
			if err := CheckFreezeCgroupSafe(tc.rel); !errors.Is(err, ErrRefuseSelfCgroupFreeze) {
				t.Fatalf("CheckFreezeCgroupSafe(%q) = %v, want ErrRefuseSelfCgroupFreeze", tc.rel, err)
			}
			if err := CheckFreezeHostCgroupDirSafe(tc.dir, cgBase); !errors.Is(err, ErrRefuseSelfCgroupFreeze) {
				t.Fatalf("CheckFreezeHostCgroupDirSafe(%q, %q) = %v, want ErrRefuseSelfCgroupFreeze", tc.dir, cgBase, err)
			}
		})
	}

	allowed := []string{
		"/kubepods.slice/kubepods-burstable.slice/kubepods-burstable-podworkload.slice/cri-containerd-workload.scope",
		"/kubepods.slice/kubepods-podguaranteed.slice/cri-containerd-workload.scope",
		agentCg + "/nested-child",
	}
	for _, rel := range allowed {
		if err := CheckFreezeCgroupSafe(rel); err != nil {
			t.Fatalf("CheckFreezeCgroupSafe(%q) unexpected error: %v", rel, err)
		}
		if err := CheckFreezeHostCgroupDirSafe(filepath.Join(cgBase, rel), cgBase); err != nil {
			t.Fatalf("CheckFreezeHostCgroupDirSafe(%q) unexpected error: %v", rel, err)
		}
	}
}

func TestKillContainerCgroupRefusesRootParentSelfAndWritesLeafOnly(t *testing.T) {
	origSelfPath := selfCgroupFilePath
	t.Cleanup(func() { selfCgroupFilePath = origSelfPath })

	fakeSelf := filepath.Join(t.TempDir(), "self-cgroup")
	const selfCg = "/kubepods.slice/kubepods-burstable.slice/kubepods-burstable-podagent.slice/cri-containerd-agent.scope"
	if err := os.WriteFile(fakeSelf, []byte("0::"+selfCg+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	selfCgroupFilePath = fakeSelf

	cgBase := filepath.Join(t.TempDir(), "cgroup")
	const targetLeaf = "/kubepods.slice/kubepods-burstable.slice/kubepods-burstable-pod1234.slice/cri-containerd-target.scope"
	const siblingLeaf = "/kubepods.slice/kubepods-burstable.slice/kubepods-burstable-pod1234.slice/cri-containerd-sidecar.scope"

	// Pre-create cgroup.kill files at root, kubepods, pod slice, self, sibling, and target leaf
	// to prove refused calls NEVER write to any cgroup.kill file!
	allDirs := []string{
		cgBase,
		filepath.Join(cgBase, "kubepods.slice"),
		filepath.Join(cgBase, "kubepods.slice/kubepods-burstable.slice"),
		filepath.Join(cgBase, "kubepods.slice/kubepods-burstable.slice/kubepods-burstable-pod1234.slice"),
		filepath.Join(cgBase, selfCg),
		filepath.Join(cgBase, siblingLeaf),
		filepath.Join(cgBase, targetLeaf),
	}
	for _, dir := range allDirs {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "cgroup.kill"), []byte("0"), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	refusedTargets := []string{
		"",
		"/",
		".",
		"/system.slice/kubelet.service",
		"/kubepods.slice",
		"/kubepods.slice/kubepods-burstable.slice",
		"/kubepods.slice/kubepods-burstable.slice/kubepods-burstable-pod1234.slice",
		"/kubepods.slice/kubepods-burstable.slice/kubepods-burstable-pod1234.slice/pause",
		"/kubepods.slice/kubepods-burstable.slice/kubepods-burstable-pod1234.slice/cri-containerd-target.scope/..",
		selfCg,
	}
	for _, bad := range refusedTargets {
		if err := KillContainerCgroup(cgBase, bad); !errors.Is(err, ErrRefuseContainerCgroupKill) {
			t.Fatalf("KillContainerCgroup(%q) = %v, want ErrRefuseContainerCgroupKill", bad, err)
		}
	}

	// Verify none of the pre-created cgroup.kill files were modified during refused calls.
	for _, dir := range allDirs {
		got, err := os.ReadFile(filepath.Join(dir, "cgroup.kill"))
		if err != nil {
			t.Fatal(err)
		}
		if string(got) != "0" {
			t.Fatalf("refused KillContainerCgroup unexpectedly wrote %q to %s/cgroup.kill", string(got), dir)
		}
	}

	// Valid container leaf cgroup writes "1" strictly to targetLeaf/cgroup.kill.
	if err := KillContainerCgroup(cgBase, targetLeaf); err != nil {
		t.Fatalf("KillContainerCgroup(valid leaf) error: %v", err)
	}
	gotLeaf, err := os.ReadFile(filepath.Join(cgBase, targetLeaf, "cgroup.kill"))
	if err != nil {
		t.Fatal(err)
	}
	if string(gotLeaf) != "1" {
		t.Fatalf("target leaf cgroup.kill = %q, want \"1\"", string(gotLeaf))
	}
	for _, untouched := range allDirs[:len(allDirs)-1] {
		got, err := os.ReadFile(filepath.Join(untouched, "cgroup.kill"))
		if err != nil {
			t.Fatal(err)
		}
		if string(got) != "0" {
			t.Fatalf("untouched cgroup %s/cgroup.kill = %q, want \"0\"", untouched, string(got))
		}
	}
}
