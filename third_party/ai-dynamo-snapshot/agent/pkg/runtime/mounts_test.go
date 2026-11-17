// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// Modifications Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/go-logr/logr"
	specs "github.com/opencontainers/runtime-spec/specs-go"
	"golang.org/x/sys/unix"

	"github.com/ai-dynamo/snapshot/agent/pkg/types"
)

func TestParseMountInfoReadOnly(t *testing.T) {
	// ReadOnly follows the per-mount options, not the superblock options.
	mounts, err := parseMountInfo(strings.NewReader(
		"100 90 0:50 / /tmp/snapshot-cuda ro,nosuid,nodev,relatime - overlay overlay rw,lowerdir=/l\n" +
			"101 90 8:1 / /models rw,relatime - ext4 /dev/sda1 ro\n"))
	if err != nil {
		t.Fatalf("parseMountInfo() error = %v", err)
	}
	want := map[string]bool{"/tmp/snapshot-cuda": true, "/models": false}
	if len(mounts) != len(want) {
		t.Fatalf("parseMountInfo() = %+v, want %d mounts", mounts, len(want))
	}
	for _, m := range mounts {
		if m.ReadOnly != want[m.MountPoint] {
			t.Errorf("%s ReadOnly = %t, want %t", m.MountPoint, m.ReadOnly, want[m.MountPoint])
		}
	}
}

func TestClassifyMounts(t *testing.T) {
	tests := []struct {
		name    string
		mounts  []types.MountInfo
		ociSpec *specs.Spec
		rootFS  string
		want    map[string]bool // mountpoint → expected IsOCIManaged
	}{
		{
			name: "mount matching OCI destination",
			mounts: []types.MountInfo{
				{MountPoint: "/etc/hostname"},
			},
			ociSpec: &specs.Spec{
				Mounts: []specs.Mount{{Destination: "/etc/hostname"}},
			},
			want: map[string]bool{"/etc/hostname": true},
		},
		{
			name: "mount with no OCI match",
			mounts: []types.MountInfo{
				{MountPoint: "/some/random/path"},
			},
			ociSpec: &specs.Spec{
				Mounts: []specs.Mount{{Destination: "/etc/hostname"}},
			},
			want: map[string]bool{"/some/random/path": false},
		},
		{
			name: "/run/ mount aliased to /var/run/ in OCI spec",
			mounts: []types.MountInfo{
				{MountPoint: "/run/secrets"},
			},
			ociSpec: &specs.Spec{
				Mounts: []specs.Mount{{Destination: "/var/run/secrets"}},
			},
			want: map[string]bool{"/run/secrets": true},
		},
		{
			name: "/var/run/ mount aliased to /run/ in OCI spec",
			mounts: []types.MountInfo{
				{MountPoint: "/var/run/secrets"},
			},
			ociSpec: &specs.Spec{
				Mounts: []specs.Mount{{Destination: "/run/secrets"}},
			},
			want: map[string]bool{"/var/run/secrets": true},
		},
		{
			name: "/run/ prefix without alias match stays unmanaged",
			mounts: []types.MountInfo{
				{MountPoint: "/run/other"},
			},
			ociSpec: &specs.Spec{
				Mounts: []specs.Mount{{Destination: "/var/run/different"}},
			},
			want: map[string]bool{"/run/other": false},
		},
		{
			name:   "nil OCI spec classifies nothing",
			mounts: []types.MountInfo{{MountPoint: "/etc/hostname"}},
			want:   map[string]bool{"/etc/hostname": false},
		},
		{
			name: "masked and readonly paths are OCI-managed",
			mounts: []types.MountInfo{
				{MountPoint: "/proc/acpi"},
				{MountPoint: "/proc/sys"},
			},
			ociSpec: &specs.Spec{
				Linux: &specs.Linux{
					MaskedPaths:   []string{"/proc/acpi"},
					ReadonlyPaths: []string{"/proc/sys"},
				},
			},
			want: map[string]bool{
				"/proc/acpi": true,
				"/proc/sys":  true,
			},
		},
		{
			name:   "empty mounts slice",
			mounts: []types.MountInfo{},
			ociSpec: &specs.Spec{
				Mounts: []specs.Mount{{Destination: "/etc/hostname"}},
			},
			want: map[string]bool{},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			result := ClassifyMounts(tc.mounts, tc.ociSpec, tc.rootFS)
			for _, m := range result {
				expected, ok := tc.want[m.MountPoint]
				if !ok {
					continue
				}
				if m.IsOCIManaged != expected {
					t.Errorf("mount %q: IsOCIManaged = %v, want %v", m.MountPoint, m.IsOCIManaged, expected)
				}
			}
		})
	}
}

func TestBuildMountPolicy(t *testing.T) {
	tests := []struct {
		name         string
		mounts       []types.MountInfo
		rootFS       string
		maskedPaths  []string
		wantExt      map[string]string // expected entries in extMap
		wantSkipped  []string          // expected entries in skipped
		wantNotInExt []string          // keys that must NOT be in extMap
	}{
		{
			name: "non-OCI /proc submount is skipped",
			mounts: []types.MountInfo{
				{MountPoint: "/proc/kcore", IsOCIManaged: false},
			},
			wantSkipped:  []string{"/proc/kcore"},
			wantNotInExt: []string{"/proc/kcore"},
		},
		{
			name: "non-OCI /sys submount is skipped",
			mounts: []types.MountInfo{
				{MountPoint: "/sys/firmware", IsOCIManaged: false},
			},
			wantSkipped:  []string{"/sys/firmware"},
			wantNotInExt: []string{"/sys/firmware"},
		},
		{
			name: "non-OCI /run submount is skipped",
			mounts: []types.MountInfo{
				{MountPoint: "/run/some-daemon", IsOCIManaged: false},
			},
			wantSkipped:  []string{"/run/some-daemon"},
			wantNotInExt: []string{"/run/some-daemon"},
		},
		{
			name: "OCI-managed /proc submount is externalized, not skipped",
			mounts: []types.MountInfo{
				{MountPoint: "/proc/acpi", IsOCIManaged: true},
			},
			wantExt: map[string]string{"/proc/acpi": "/proc/acpi"},
		},
		{
			name: "/dev/shm tmpfs is not externalized",
			mounts: []types.MountInfo{
				{MountPoint: "/dev/shm", FSType: "tmpfs"},
			},
			wantNotInExt: []string{"/dev/shm"},
		},
		{
			name: "/dev/shm non-tmpfs is externalized",
			mounts: []types.MountInfo{
				{MountPoint: "/dev/shm", FSType: "bind"},
			},
			wantExt: map[string]string{"/dev/shm": "/dev/shm"},
		},
		{
			name: "normal mount is externalized",
			mounts: []types.MountInfo{
				{MountPoint: "/etc/hostname", IsOCIManaged: true},
			},
			wantExt: map[string]string{"/etc/hostname": "/etc/hostname"},
		},
		{
			name: "empty mount point is ignored",
			mounts: []types.MountInfo{
				{MountPoint: ""},
			},
			wantExt: map[string]string{},
		},
		{
			name:   "masked path non-dir file maps to /dev/null",
			mounts: []types.MountInfo{},
			rootFS: func() string {
				dir := t.TempDir()
				if err := os.WriteFile(filepath.Join(dir, "proc"), []byte("x"), 0644); err != nil {
					t.Fatalf("write masked file: %v", err)
				}
				return dir
			}(),
			maskedPaths: []string{"/proc"},
			wantExt:     map[string]string{"/proc": "/dev/null"},
		},
		{
			name:   "masked path directory is ignored",
			mounts: []types.MountInfo{},
			rootFS: func() string {
				dir := t.TempDir()
				if err := os.MkdirAll(filepath.Join(dir, "proc"), 0755); err != nil {
					t.Fatalf("mkdir masked dir: %v", err)
				}
				return dir
			}(),
			maskedPaths:  []string{"/proc"},
			wantNotInExt: []string{"/proc"},
		},
		{
			name:         "masked path that doesn't exist is ignored",
			mounts:       []types.MountInfo{},
			rootFS:       t.TempDir(),
			maskedPaths:  []string{"/nonexistent"},
			wantNotInExt: []string{"/nonexistent"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			extMap, skipped := BuildMountPolicy(tc.mounts, tc.rootFS, tc.maskedPaths)

			for k, v := range tc.wantExt {
				got, ok := extMap[k]
				if !ok {
					t.Errorf("expected extMap[%q] to exist", k)
					continue
				}
				if got != v {
					t.Errorf("extMap[%q] = %q, want %q", k, got, v)
				}
			}
			for _, k := range tc.wantNotInExt {
				if _, ok := extMap[k]; ok {
					t.Errorf("extMap should not contain %q", k)
				}
			}
			if tc.wantSkipped != nil {
				skippedSet := make(map[string]struct{}, len(skipped))
				for _, s := range skipped {
					skippedSet[s] = struct{}{}
				}
				for _, want := range tc.wantSkipped {
					if _, ok := skippedSet[want]; !ok {
						t.Errorf("expected %q in skipped list, got %v", want, skipped)
					}
				}
			}
		})
	}
}

func TestNormalizeOCIPath(t *testing.T) {
	tests := []struct {
		name   string
		raw    string
		rootFS string
		want   string
	}{
		{name: "normal absolute path", raw: "/etc/hostname", want: "/etc/hostname"},
		{name: "empty string", raw: "", want: ""},
		{name: "whitespace only", raw: "   ", want: ""},
		{name: "dot path", raw: ".", want: ""},
		{name: "path with trailing slashes cleaned", raw: "/etc/hostname///", want: "/etc/hostname"},
		{
			name: "with rootFS strips prefix via securejoin",
			raw:  "/etc/hostname",
			// SecureJoin(rootFS, "/etc/hostname") → rootFS+"/etc/hostname", then strip rootFS prefix
			rootFS: "/tmp/fakefs",
			want:   "/etc/hostname",
		},
		{
			name:   "root path with rootFS returns /",
			raw:    "/",
			rootFS: "/tmp/fakefs",
			want:   "/",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := normalizeOCIPath(tc.raw, tc.rootFS)
			if got != tc.want {
				t.Errorf("normalizeOCIPath(%q, %q) = %q, want %q", tc.raw, tc.rootFS, got, tc.want)
			}
		})
	}
}

func TestDatasetAndEmptyDirVolumeSupport(t *testing.T) {
	// Verify CSI FUSE (fuse.gcsfuse), NFS4, and Lustre mounts are externalized even if non-OCI.
	extMap, skipped := BuildMountPolicy([]types.MountInfo{
		{MountPoint: "/mnt/gcs-dataset", FSType: "fuse.gcsfuse", IsOCIManaged: false},
		{MountPoint: "/mnt/filestore", FSType: "nfs4", IsOCIManaged: false},
		{MountPoint: "/mnt/lustre", FSType: "lustre", IsOCIManaged: false},
		{MountPoint: "/run/gcsfuse-submount", FSType: "fuse", IsOCIManaged: false},
	}, "", nil)
	for _, mp := range []string{"/mnt/gcs-dataset", "/mnt/filestore", "/mnt/lustre", "/run/gcsfuse-submount"} {
		if extMap[mp] != mp {
			t.Fatalf("expected dataset mount %s to be externalized in extMap, got %v (skipped=%v)", mp, extMap, skipped)
		}
	}

	// Verify Pod-local emptyDir volume classification and archiving.
	if !IsPodLocalEmptyDirMount(specs.Mount{
		Destination: "/mnt/dataset",
		Source:      "/var/lib/kubelet/pods/1234/volumes/kubernetes.io~empty-dir/dataset",
		Options:     []string{"rw", "rbind"},
	}) {
		t.Fatal("expected writable emptyDir dataset mount to be classified as Pod-local emptyDir")
	}
	if IsPodLocalEmptyDirMount(specs.Mount{
		Destination: "/snapshot-control",
		Source:      "/var/lib/kubelet/pods/1234/volumes/kubernetes.io~empty-dir/snapshot-control",
		Options:     []string{"rw", "rbind"},
	}) {
		t.Fatal("expected /snapshot-control to be excluded from Pod-local emptyDir archiving")
	}
	if IsPodLocalEmptyDirMount(specs.Mount{
		Destination: "/var/criu-work",
		Source:      "/var/lib/kubelet/pods/1234/volumes/kubernetes.io~empty-dir/criu-work",
		Options:     []string{"rw", "rbind"},
	}) {
		t.Fatal("expected /var/criu-work to be excluded from Pod-local emptyDir archiving")
	}

	fakeKubeletPods := filepath.Join(t.TempDir(), "var/lib/kubelet/pods")
	origKubeletRoot := kubeletPodsRootDir
	kubeletPodsRootDir = fakeKubeletPods
	t.Cleanup(func() { kubeletPodsRootDir = origKubeletRoot })

	ckptDir := t.TempDir()
	datasetDir := filepath.Join(fakeKubeletPods, "1234", "volumes", "kubernetes.io~empty-dir", "dataset")
	if err := os.MkdirAll(datasetDir, 0o755); err != nil {
		t.Fatal(err)
	}
	shardPath := filepath.Join(datasetDir, "shard_00.bin")
	if err := os.WriteFile(shardPath, []byte("0123456789abcdef"), 0o644); err != nil {
		t.Fatal(err)
	}
	spec := &specs.Spec{
		Mounts: []specs.Mount{
			{
				Destination: "/mnt/dataset",
				Source:      datasetDir,
				Options:     []string{"rw", "rbind"},
			},
		},
	}
	if err := CaptureEmptyDirVolumes("", spec, ckptDir, logr.Discard()); err != nil {
		t.Fatalf("CaptureEmptyDirVolumes() error = %v", err)
	}
	members, err := archiveMembers(filepath.Join(ckptDir, rootfsDiffFilename))
	if err != nil {
		t.Fatalf("archiveMembers() error = %v", err)
	}
	if _, ok := members["mnt/dataset/shard_00.bin"]; !ok {
		t.Fatalf("expected mnt/dataset/shard_00.bin in rootfs-diff.tar, got %v", members)
	}
}

func TestShouldRemountProcSys(t *testing.T) {
	tests := []struct {
		name   string
		mounts []types.MountInfo
		want   bool
	}{
		{
			name: "privileged container with rw /proc and no /proc/sys submount",
			mounts: []types.MountInfo{
				{MountPoint: "/proc", FSType: "proc", ReadOnly: false},
			},
			want: false,
		},
		{
			name: "unprivileged container with ro /proc/sys submount",
			mounts: []types.MountInfo{
				{MountPoint: "/proc", FSType: "proc", ReadOnly: false},
				{MountPoint: "/proc/sys", FSType: "proc", ReadOnly: true},
			},
			want: true,
		},
		{
			name: "container with rw /proc/sys submount",
			mounts: []types.MountInfo{
				{MountPoint: "/proc", FSType: "proc", ReadOnly: false},
				{MountPoint: "/proc/sys", FSType: "proc", ReadOnly: false},
			},
			want: false,
		},
		{
			name: "overmounted /proc/sys uses topmost mount state",
			mounts: []types.MountInfo{
				{MountPoint: "/proc/sys", FSType: "proc", ReadOnly: true},
				{MountPoint: "/proc/sys", FSType: "proc", ReadOnly: false},
			},
			want: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := shouldRemountProcSys(tc.mounts); got != tc.want {
				t.Fatalf("shouldRemountProcSys() = %t, want %t", got, tc.want)
			}
		})
	}
}

func TestPrepareProcSysReadWriteMasksNonNamespacedSysctls(t *testing.T) {
	// Verify exact 20-entry upstream CRIU snapshot f3c21d70 (post-v4.2.1) allowlist and absence of host-global sysctls.
	wantAllowlist := []string{
		"kernel/ns_last_pid",
		"kernel/shmmax",
		"kernel/shmall",
		"kernel/shmmni",
		"kernel/shm_rmid_forced",
		"kernel/shm_next_id",
		"kernel/msgmax",
		"kernel/msgmni",
		"kernel/msgmnb",
		"kernel/auto_msgmni",
		"kernel/msg_next_id",
		"kernel/sem",
		"kernel/sem_next_id",
		"kernel/hostname",
		"kernel/domainname",
		"fs/mqueue/queues_max",
		"fs/mqueue/msg_max",
		"fs/mqueue/msgsize_max",
		"fs/mqueue/msg_default",
		"fs/mqueue/msgsize_default",
	}
	if len(AllowedCRIUProcSysRelPaths) != len(wantAllowlist) {
		t.Fatalf("AllowedCRIUProcSysRelPaths len = %d, want %d (%v)", len(AllowedCRIUProcSysRelPaths), len(wantAllowlist), AllowedCRIUProcSysRelPaths)
	}
	for i, want := range wantAllowlist {
		if AllowedCRIUProcSysRelPaths[i] != want {
			t.Fatalf("AllowedCRIUProcSysRelPaths[%d] = %q, want %q", i, AllowedCRIUProcSysRelPaths[i], want)
		}
	}
	for _, forbidden := range []string{"kernel/core_pattern", "kernel/modprobe", "kernel/hotplug", "vm/panic_on_oom"} {
		for _, allowed := range AllowedCRIUProcSysRelPaths {
			if allowed == forbidden {
				t.Fatalf("forbidden non-namespaced sysctl %q must never appear in AllowedCRIUProcSysRelPaths", forbidden)
			}
		}
	}
	if err := RemountProcSys(true); err == nil {
		t.Fatal("expected RemountProcSys(true) to refuse whole-tree /proc/sys rw remount")
	}

	if os.Getenv("HIBERNAUT_PROCSYS_SUBTEST") == "1" {
		fakeProcSys := filepath.Join(t.TempDir(), "proc-sys")
		if err := os.MkdirAll(fakeProcSys, 0o755); err != nil {
			t.Fatal(err)
		}
		baseFlags := uintptr(unix.MS_NOSUID | unix.MS_NODEV | unix.MS_NOEXEC)
		if err := unix.Mount("tmpfs", fakeProcSys, "tmpfs", baseFlags, "size=64k,mode=0755"); err != nil {
			t.Fatalf("mount fake proc-sys tmpfs: %v", err)
		}
		t.Cleanup(func() { _ = unix.Unmount(fakeProcSys, unix.MNT_DETACH) })
		for _, subDir := range []string{"kernel", "vm", "net/ipv4", "fs/mqueue"} {
			if err := os.MkdirAll(filepath.Join(fakeProcSys, subDir), 0o755); err != nil {
				t.Fatal(err)
			}
		}
		// Populate allowlisted files (leaving some optional ones like kernel/shm_next_id absent
		// to verify ENOENT tolerance) plus non-allowlisted host-global sysctls.
		for rel, val := range map[string]string{
			"kernel/core_pattern":          "core\n",
			"kernel/modprobe":              "/sbin/modprobe\n",
			"vm/panic_on_oom":              "0\n",
			"net/ipv4/ip_local_port_range": "32768\t60999\n",
			"kernel/ns_last_pid":           "100\n",
			"kernel/shmmax":                "65536\n",
			"kernel/hostname":              "pod-a\n",
			"fs/mqueue/queues_max":         "256\n",
		} {
			if err := os.WriteFile(filepath.Join(fakeProcSys, rel), []byte(val), 0o644); err != nil {
				t.Fatal(err)
			}
		}
		if err := unix.Mount("", fakeProcSys, "", unix.MS_BIND|unix.MS_REMOUNT|unix.MS_RDONLY|baseFlags, ""); err != nil {
			t.Fatalf("remount fake proc-sys ro: %v", err)
		}

		restoreFn, err := prepareProcSysReadWriteAt(fakeProcSys, "/proc/self/mountinfo")
		if err != nil {
			t.Fatalf("prepareProcSysReadWriteAt: %v", err)
		}

		// Verify /proc/sys root ITSELF stayed MS_RDONLY|MS_NOSUID|MS_NODEV|MS_NOEXEC!
		var sfs unix.Statfs_t
		if err := unix.Statfs(fakeProcSys, &sfs); err != nil {
			t.Fatal(err)
		}
		for _, wantFlag := range []int64{unix.MS_RDONLY, unix.MS_NOSUID, unix.MS_NODEV, unix.MS_NOEXEC} {
			if sfs.Flags&wantFlag == 0 {
				t.Fatalf("fake proc-sys root lost required mount flag %#x during allowlist bind (flags=%#x)", wantFlag, sfs.Flags)
			}
		}

		// Allowlisted container-namespaced sysctls are writable with MS_NOSUID|MS_NODEV|MS_NOEXEC preserved.
		for _, allowedRel := range []string{"kernel/ns_last_pid", "kernel/shmmax", "kernel/hostname", "fs/mqueue/queues_max"} {
			p := filepath.Join(fakeProcSys, allowedRel)
			if err := os.WriteFile(p, []byte("131072\n"), 0o644); err != nil {
				t.Fatalf("expected allowlisted sysctl %s writable, got %v", allowedRel, err)
			}
			var bindSfs unix.Statfs_t
			if err := unix.Statfs(p, &bindSfs); err != nil {
				t.Fatal(err)
			}
			for _, wantFlag := range []int64{unix.MS_NOSUID, unix.MS_NODEV, unix.MS_NOEXEC} {
				if bindSfs.Flags&wantFlag == 0 {
					t.Fatalf("allowlisted bind %s lost mount flag %#x (flags=%#x)", allowedRel, wantFlag, bindSfs.Flags)
				}
			}
		}

		// Non-allowlisted sysctls MUST remain EROFS!
		for _, protected := range []string{"kernel/core_pattern", "kernel/modprobe", "vm/panic_on_oom", "net/ipv4/ip_local_port_range"} {
			p := filepath.Join(fakeProcSys, protected)
			if wrErr := os.WriteFile(p, []byte("|/evil\n"), 0o644); !errors.Is(wrErr, unix.EROFS) {
				t.Fatalf("expected EROFS writing non-allowlisted %s, got %v", protected, wrErr)
			}
			if rmErr := os.Remove(p); !errors.Is(rmErr, unix.EROFS) {
				t.Fatalf("expected EROFS removing non-allowlisted %s on MS_RDONLY /proc/sys, got %v", protected, rmErr)
			}
		}

		// Detach temporary file binds and verify post-detach open(O_WRONLY) returns EROFS + idempotency.
		if err := restoreFn(); err != nil {
			t.Fatalf("first restoreFn() error: %v", err)
		}
		if err := restoreFn(); err != nil {
			t.Fatalf("second idempotent restoreFn() error: %v", err)
		}
		for _, allowedRel := range []string{"kernel/ns_last_pid", "kernel/shmmax", "kernel/hostname", "fs/mqueue/queues_max"} {
			if wrErr := os.WriteFile(filepath.Join(fakeProcSys, allowedRel), []byte("99\n"), 0o644); !errors.Is(wrErr, unix.EROFS) {
				t.Fatalf("expected EROFS on %s after restoreFn(), got %v", allowedRel, wrErr)
			}
		}

		// Symlink component inside /proc/sys must be rejected fail-closed with ELOOP!
		symlinkRoot := filepath.Join(t.TempDir(), "proc-sys-symlink")
		if err := os.MkdirAll(symlinkRoot, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := unix.Mount("tmpfs", symlinkRoot, "tmpfs", baseFlags, "size=64k,mode=0755"); err != nil {
			t.Fatalf("mount symlink test tmpfs: %v", err)
		}
		t.Cleanup(func() { _ = unix.Unmount(symlinkRoot, unix.MNT_DETACH) })
		if err := os.MkdirAll(filepath.Join(symlinkRoot, "kernel"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(symlinkRoot, "kernel/core_pattern"), []byte("core\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink("core_pattern", filepath.Join(symlinkRoot, "kernel/shmmax")); err != nil {
			t.Fatal(err)
		}
		if err := unix.Mount("", symlinkRoot, "", unix.MS_BIND|unix.MS_REMOUNT|unix.MS_RDONLY|baseFlags, ""); err != nil {
			t.Fatal(err)
		}
		if _, symErr := prepareProcSysReadWriteAt(symlinkRoot, "/proc/self/mountinfo"); !errors.Is(symErr, unix.ELOOP) {
			t.Fatalf("expected ELOOP rejecting symlinked allowlisted sysctl, got %v", symErr)
		}

		// Teardown unmount failure must fail closed when post-detach open(O_WRONLY) remains writable!
		failTeardownRoot := filepath.Join(t.TempDir(), "proc-sys-fail-teardown")
		if err := os.MkdirAll(failTeardownRoot, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := unix.Mount("tmpfs", failTeardownRoot, "tmpfs", baseFlags, "size=64k,mode=0755"); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = unix.Unmount(failTeardownRoot, unix.MNT_DETACH) })
		if err := os.MkdirAll(filepath.Join(failTeardownRoot, "kernel"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(failTeardownRoot, "kernel/shmmax"), []byte("1\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := unix.Mount("", failTeardownRoot, "", unix.MS_BIND|unix.MS_REMOUNT|unix.MS_RDONLY|baseFlags, ""); err != nil {
			t.Fatal(err)
		}
		failRestoreFn, err := prepareProcSysReadWriteAt(failTeardownRoot, "/proc/self/mountinfo")
		if err != nil {
			t.Fatal(err)
		}
		origUnmount := unmountProcSysBindFunc
		unmountProcSysBindFunc = func(string, int) error { return nil }
		teardownErr := failRestoreFn()
		unmountProcSysBindFunc = origUnmount
		_ = unix.Unmount(filepath.Join(failTeardownRoot, "kernel/shmmax"), unix.MNT_DETACH|unix.UMOUNT_NOFOLLOW)
		if teardownErr == nil || !strings.Contains(teardownErr.Error(), "remained writable") {
			t.Fatalf("expected post-detach EROFS verification error when bind remained writable, got %v", teardownErr)
		}
		return
	}

	cmd := exec.Command(os.Args[0], "-test.run=^TestPrepareProcSysReadWriteMasksNonNamespacedSysctls$", "-test.v")
	cmd.Env = append(os.Environ(), "HIBERNAUT_PROCSYS_SUBTEST=1")
	cmd.SysProcAttr = &syscall.SysProcAttr{
		Cloneflags:  syscall.CLONE_NEWUSER | syscall.CLONE_NEWNS,
		UidMappings: []syscall.SysProcIDMap{{ContainerID: 0, HostID: os.Getuid(), Size: 1}},
		GidMappings: []syscall.SysProcIDMap{{ContainerID: 0, HostID: os.Getgid(), Size: 1}},
	}
	out, err := cmd.CombinedOutput()
	if errors.Is(err, syscall.EPERM) || (strings.Contains(string(out), "operation not permitted") && strings.Contains(string(out), "fork/exec")) {
		t.Skipf("unprivileged CLONE_NEWUSER|CLONE_NEWNS unavailable: %v (%s)", err, out)
	}
	if err != nil {
		t.Fatalf("proc-sys protection subtest failed: %v\n%s", err, out)
	}
}

func TestBuildMountPolicyWithActiveGPUsSkipsStaleNvidiaAliases(t *testing.T) {
	mounts := []types.MountInfo{
		{MountPoint: "/dev/nvidia0", IsOCIManaged: false},
		{MountPoint: "/dev/nvidia1", IsOCIManaged: false},
		{MountPoint: "/dev/nvidiactl", IsOCIManaged: true},
		{MountPoint: "/dev/nvidia-uvm", IsOCIManaged: true},
		{MountPoint: "/dev/nvidia-caps/nvidia-cap1", IsOCIManaged: true},
		{MountPoint: "/etc/hosts", IsOCIManaged: true},
	}

	extMap, skipped := BuildMountPolicyWithActiveGPUs(
		mounts,
		"",
		nil,
		map[string]string{"GPU-B": "/dev/nvidia1"},
	)
	if _, exists := extMap["/dev/nvidia0"]; exists {
		t.Fatalf("expected stale /dev/nvidia0 to be excluded from extMap, got %v", extMap)
	}
	foundSkipped := false
	for _, s := range skipped {
		if s == "/dev/nvidia0" {
			foundSkipped = true
			break
		}
	}
	if !foundSkipped {
		t.Fatalf("expected /dev/nvidia0 in skipped list, got %v", skipped)
	}
	for _, mustKeep := range []string{
		"/dev/nvidia1",
		"/dev/nvidiactl",
		"/dev/nvidia-uvm",
		"/dev/nvidia-caps/nvidia-cap1",
		"/etc/hosts",
	} {
		if extMap[mustKeep] != mustKeep {
			t.Fatalf("expected %s to remain externalized in extMap, got %v", mustKeep, extMap)
		}
	}

	// Empty activeGPUPaths preserves legacy behavior where all /dev/nvidiaN mounts are externalized.
	legacyExt, _ := BuildMountPolicyWithActiveGPUs(mounts, "", nil, nil)
	if legacyExt["/dev/nvidia0"] != "/dev/nvidia0" || legacyExt["/dev/nvidia1"] != "/dev/nvidia1" {
		t.Fatalf("expected legacy empty activeGPUPaths to keep both /dev/nvidia0 and /dev/nvidia1, got %v", legacyExt)
	}
}
