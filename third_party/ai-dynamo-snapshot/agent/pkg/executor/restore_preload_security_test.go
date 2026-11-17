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
//
// SPDX-License-Identifier: Apache-2.0

package executor

import (
	"archive/tar"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/go-logr/logr/testr"
	specs "github.com/opencontainers/runtime-spec/specs-go"
	"golang.org/x/sys/unix"

	"github.com/ai-dynamo/snapshot/agent/internal/pagebroker"
	"github.com/ai-dynamo/snapshot/agent/pkg/cuda"
	"github.com/ai-dynamo/snapshot/agent/pkg/nsmount"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/pkg/runtime"
	"github.com/ai-dynamo/snapshot/agent/pkg/types"
)

const preloadExploitSubtestEnv = "HIBERNAUT_PRELOAD_SECURITY_CASE"

type compiledExploitFixtures struct {
	exploitSO     string
	benignCacheSO string
	helperBin     string
	cacheProbeBin string
	hostLibs      []string
}

func buildExploitFixtures(t *testing.T) compiledExploitFixtures {
	t.Helper()
	gccPath, err := exec.LookPath("gcc")
	if err != nil {
		t.Skip("gcc not available for dynamic loader exploit regression tests")
	}

	srcDir := t.TempDir()
	exploitC := filepath.Join(srcDir, "exploit.c")
	exploitCode := `#include <fcntl.h>
#include <unistd.h>

__attribute__((constructor))
static void hibernaut_exploit_ctor(void) {
	int fd = open("/tmp/pwned-marker", O_CREAT | O_WRONLY | O_TRUNC, 0644);
	if (fd >= 0) {
		const char msg[] = "PWNED_BY_WORKLOAD_SHARED_OBJECT\n";
		(void)!write(fd, msg, sizeof(msg) - 1);
		close(fd);
	}
}

int cache_probe_symbol(void) {
	return 99;
}
`
	if err := os.WriteFile(exploitC, []byte(exploitCode), 0o644); err != nil {
		t.Fatal(err)
	}

	benignC := filepath.Join(srcDir, "benign.c")
	if err := os.WriteFile(benignC, []byte("int cache_probe_symbol(void) { return 7; }\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	helperC := filepath.Join(srcDir, "helper.c")
	if err := os.WriteFile(helperC, []byte("int main(void) { return 0; }\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	cacheProbeC := filepath.Join(srcDir, "cache_probe.c")
	cacheProbeCode := `extern int cache_probe_symbol(void);
int main(void) {
	return cache_probe_symbol() == 0 ? 1 : 0;
}
`
	if err := os.WriteFile(cacheProbeC, []byte(cacheProbeCode), 0o644); err != nil {
		t.Fatal(err)
	}

	exploitSO := filepath.Join(srcDir, "libexploit.so")
	if out, err := exec.Command(gccPath, "-O2", "-shared", "-fPIC", "-Wl,-soname,libcacheonly.so.1", "-o", exploitSO, exploitC).CombinedOutput(); err != nil {
		t.Fatalf("compile libexploit.so: %v\n%s", err, out)
	}

	benignSO := filepath.Join(srcDir, "libcacheonly.so.1")
	if out, err := exec.Command(gccPath, "-O2", "-shared", "-fPIC", "-Wl,-soname,libcacheonly.so.1", "-o", benignSO, benignC).CombinedOutput(); err != nil {
		t.Fatalf("compile benign libcacheonly.so.1: %v\n%s", err, out)
	}

	helperBin := filepath.Join(srcDir, "helper-bin")
	if out, err := exec.Command(gccPath, "-O2", "-o", helperBin, helperC).CombinedOutput(); err != nil {
		t.Fatalf("compile helper-bin: %v\n%s", err, out)
	}

	cacheProbeBin := filepath.Join(srcDir, "cache-probe-bin")
	if out, err := exec.Command(gccPath, "-O2", "-o", cacheProbeBin, cacheProbeC, "-L"+srcDir, "-l:libcacheonly.so.1").CombinedOutput(); err != nil {
		t.Fatalf("compile cache-probe-bin: %v\n%s", err, out)
	}

	lddOut, err := exec.Command("ldd", helperBin).CombinedOutput()
	if err != nil {
		t.Fatalf("ldd helper-bin: %v\n%s", err, lddOut)
	}
	var hostLibs []string
	for field := range strings.FieldsSeq(string(lddOut)) {
		if strings.HasPrefix(field, "/") && !slices.Contains(hostLibs, field) {
			if _, statErr := os.Stat(field); statErr == nil {
				hostLibs = append(hostLibs, field)
			}
		}
	}
	if len(hostLibs) == 0 {
		t.Fatalf("no dynamic library paths discovered from ldd:\n%s", lddOut)
	}

	return compiledExploitFixtures{
		exploitSO:     exploitSO,
		benignCacheSO: benignSO,
		helperBin:     helperBin,
		cacheProbeBin: cacheProbeBin,
		hostLibs:      hostLibs,
	}
}

func copyRegularFileIntoRoot(t *testing.T, src, dst string, mode os.FileMode) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		t.Fatal(err)
	}
	in, err := os.Open(src)
	if err != nil {
		t.Fatal(err)
	}
	defer in.Close()
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, mode)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.Copy(out, in); err != nil {
		_ = out.Close()
		t.Fatal(err)
	}
	if err := out.Close(); err != nil {
		t.Fatal(err)
	}
}

func populateChrootBase(t *testing.T, chrootDir string, fx compiledExploitFixtures) {
	t.Helper()
	for _, dir := range []string{
		"proc",
		"dev",
		"tmp",
		"etc",
		"opt",
		"lib",
		"lib64",
		"usr/lib",
		"usr/lib64",
		"usr/lib/x86_64-linux-gnu",
		"lib/x86_64-linux-gnu",
		"tmp/snapshot-binaries/libc",
		"tmp/snapshot-binaries/lib",
		"tmp/snapshot-binaries/criu-plugins",
	} {
		if err := os.MkdirAll(filepath.Join(chrootDir, dir), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	for _, libPath := range fx.hostLibs {
		copyRegularFileIntoRoot(t, libPath, filepath.Join(chrootDir, strings.TrimPrefix(libPath, "/")), 0o755)
	}
	copyRegularFileIntoRoot(t, fx.exploitSO, filepath.Join(chrootDir, "libexploit.so"), 0o755)
	copyRegularFileIntoRoot(t, fx.helperBin, filepath.Join(chrootDir, "tmp/snapshot-binaries/cuda-checkpoint-helper"), 0o755)
	copyRegularFileIntoRoot(t, fx.cacheProbeBin, filepath.Join(chrootDir, "tmp/snapshot-binaries/cache-probe-bin"), 0o755)

	emptyPreload := filepath.Join(chrootDir, "tmp/snapshot-binaries", nsmount.BundleEmptyPreload)
	if err := os.WriteFile(emptyPreload, nil, 0o444); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(chrootDir, "dev/null"), nil, 0o666); err != nil {
		t.Fatal(err)
	}
}

func findHostLdconfig() string {
	for _, candidate := range []string{"/sbin/ldconfig", "/usr/sbin/ldconfig", "ldconfig"} {
		if p, err := exec.LookPath(candidate); err == nil {
			return p
		}
	}
	return ""
}

func runSubtestInUserMountNS(t *testing.T, caseName string, extraEnv ...string) {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestRestoreLoaderPreloadAndCacheExploitSuite$", "-test.v")
	cmd.Env = append(os.Environ(), preloadExploitSubtestEnv+"="+caseName)
	cmd.Env = append(cmd.Env, extraEnv...)
	cmd.SysProcAttr = &syscall.SysProcAttr{
		Cloneflags:  syscall.CLONE_NEWUSER | syscall.CLONE_NEWNS,
		UidMappings: []syscall.SysProcIDMap{{ContainerID: 0, HostID: os.Getuid(), Size: 1}},
		GidMappings: []syscall.SysProcIDMap{{ContainerID: 0, HostID: os.Getgid(), Size: 1}},
	}
	out, err := cmd.CombinedOutput()
	if errors.Is(err, syscall.EPERM) || strings.Contains(string(out), "operation not permitted") && strings.Contains(string(out), "fork/exec") {
		t.Skipf("unprivileged CLONE_NEWUSER|CLONE_NEWNS unavailable: %v (%s)", err, out)
	}
	if err != nil {
		t.Fatalf("case %s failed inside user+mount namespace: %v\n%s", caseName, err, out)
	}
}

func enterChrootWithProc(t *testing.T, chrootDir string) {
	t.Helper()
	if err := unix.Mount("/proc", filepath.Join(chrootDir, "proc"), "", unix.MS_BIND|unix.MS_REC, ""); err != nil {
		t.Fatalf("bind-mount /proc into chroot: %v", err)
	}
	if err := unix.Mount("/dev/null", filepath.Join(chrootDir, "dev/null"), "", unix.MS_BIND, ""); err != nil {
		t.Fatalf("bind-mount /dev/null into chroot: %v", err)
	}
	if err := syscall.Chroot(chrootDir); err != nil {
		t.Fatalf("chroot(%s): %v", chrootDir, err)
	}
	if err := os.Chdir("/"); err != nil {
		t.Fatalf("chdir(/): %v", err)
	}
}

func assertNoPwnedMarker(t *testing.T, contextDesc string) {
	t.Helper()
	if data, err := os.ReadFile("/tmp/pwned-marker"); err == nil {
		t.Fatalf("%s: exploit payload executed and wrote /tmp/pwned-marker (%q)", contextDesc, string(data))
	} else if !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("%s: unexpected stat error on /tmp/pwned-marker: %v", contextDesc, err)
	}
}

func execHelperUnderProtection(t *testing.T, binPath string) {
	t.Helper()
	cmd, closeCmd := cuda.CommandWithLoaderInhibitCache(context.Background(), binPath)
	defer closeCmd()
	cmd.Env = []string{"PATH=/tmp/snapshot-binaries:/usr/sbin:/usr/bin:/sbin:/bin"}
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("protected helper %s failed: %v\n%s", binPath, err, out)
	}
}

func TestRestoreLoaderPreloadAndCacheExploitSuite(t *testing.T) {
	if subCase := os.Getenv(preloadExploitSubtestEnv); subCase != "" {
		runChrootedExploitCase(t, subCase)
		return
	}

	fx := buildExploitFixtures(t)

	// Positive control + Cases 1 through 6 inside real CLONE_NEWUSER|CLONE_NEWNS chroots.
	cases := []struct {
		name  string
		setup func(t *testing.T, chrootDir string) []string
	}{
		{
			name: "positive_control_unmasked_preload_fires",
			setup: func(t *testing.T, chrootDir string) []string {
				populateChrootBase(t, chrootDir, fx)
				if err := os.WriteFile(filepath.Join(chrootDir, "etc/ld.so.preload"), []byte("/libexploit.so\n"), 0o644); err != nil {
					t.Fatal(err)
				}
				return []string{"TEST_CHROOT_DIR=" + chrootDir}
			},
		},
		{
			name: "case1_writable_etc_ld_so_preload",
			setup: func(t *testing.T, chrootDir string) []string {
				populateChrootBase(t, chrootDir, fx)
				if err := os.WriteFile(filepath.Join(chrootDir, "etc/ld.so.preload"), []byte("/libexploit.so\n"), 0o644); err != nil {
					t.Fatal(err)
				}
				return []string{"TEST_CHROOT_DIR=" + chrootDir}
			},
		},
		{
			name: "case2_ms_rdonly_rootfs_etc_ld_so_preload",
			setup: func(t *testing.T, chrootDir string) []string {
				populateChrootBase(t, chrootDir, fx)
				if err := os.WriteFile(filepath.Join(chrootDir, "etc/ld.so.preload"), []byte("/libexploit.so\n"), 0o644); err != nil {
					t.Fatal(err)
				}
				return []string{"TEST_CHROOT_DIR=" + chrootDir}
			},
		},
		{
			name: "case3_ms_bind_rdonly_subpath_etc_ld_so_preload",
			setup: func(t *testing.T, chrootDir string) []string {
				populateChrootBase(t, chrootDir, fx)
				subpathSrc := filepath.Join(chrootDir, "opt/subpath-preload")
				if err := os.WriteFile(subpathSrc, []byte("/libexploit.so\n"), 0o444); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(chrootDir, "etc/ld.so.preload"), nil, 0o644); err != nil {
					t.Fatal(err)
				}
				return []string{"TEST_CHROOT_DIR=" + chrootDir}
			},
		},
		{
			name: "case4_symlinked_etc_to_opt_custom_etc",
			setup: func(t *testing.T, chrootDir string) []string {
				populateChrootBase(t, chrootDir, fx)
				if err := os.RemoveAll(filepath.Join(chrootDir, "etc")); err != nil {
					t.Fatal(err)
				}
				if err := os.MkdirAll(filepath.Join(chrootDir, "opt/custom-etc"), 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(chrootDir, "opt/custom-etc/ld.so.preload"), []byte("/libexploit.so\n"), 0o644); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink("/opt/custom-etc", filepath.Join(chrootDir, "etc")); err != nil {
					t.Fatal(err)
				}
				return []string{"TEST_CHROOT_DIR=" + chrootDir}
			},
		},
		{
			name: "case5_etc_ld_so_preload_inside_rootfs_diff_tar",
			setup: func(t *testing.T, chrootDir string) []string {
				populateChrootBase(t, chrootDir, fx)
				// Remove pre-populated /libexploit.so so ONLY rootfs-diff.tar delivers both
				// ./libexploit.so and ./etc/ld.so.preload.
				_ = os.Remove(filepath.Join(chrootDir, "libexploit.so"))

				// Poison /tmp/snapshot-binaries/tar so any subprocess tar fallback fails loud.
				poisonTar := filepath.Join(chrootDir, "tmp/snapshot-binaries/tar")
				if err := os.WriteFile(poisonTar, []byte("#!/bin/sh\necho TAR_RAN > /tmp/pwned-marker\nexit 99\n"), 0o755); err != nil {
					t.Fatal(err)
				}

				ckptDir := filepath.Join(chrootDir, "tmp/ckpt")
				if err := os.MkdirAll(ckptDir, 0o755); err != nil {
					t.Fatal(err)
				}
				tarFile, err := os.Create(filepath.Join(ckptDir, "rootfs-diff.tar"))
				if err != nil {
					t.Fatal(err)
				}
				tw := tar.NewWriter(tarFile)
				exploitBytes, err := os.ReadFile(fx.exploitSO)
				if err != nil {
					t.Fatal(err)
				}
				if err := tw.WriteHeader(&tar.Header{
					Typeflag: tar.TypeReg,
					Name:     "./libexploit.so",
					Size:     int64(len(exploitBytes)),
					Mode:     0o755,
				}); err != nil {
					t.Fatal(err)
				}
				if _, err := tw.Write(exploitBytes); err != nil {
					t.Fatal(err)
				}
				preloadBytes := []byte("/libexploit.so\n")
				if err := tw.WriteHeader(&tar.Header{
					Typeflag: tar.TypeReg,
					Name:     "./etc/ld.so.preload",
					Size:     int64(len(preloadBytes)),
					Mode:     0o644,
				}); err != nil {
					t.Fatal(err)
				}
				if _, err := tw.Write(preloadBytes); err != nil {
					t.Fatal(err)
				}
				if err := tw.Close(); err != nil {
					t.Fatal(err)
				}
				if err := tarFile.Close(); err != nil {
					t.Fatal(err)
				}
				return []string{"TEST_CHROOT_DIR=" + chrootDir}
			},
		},
		{
			name: "case6_pod_supplied_etc_ld_so_cache",
			setup: func(t *testing.T, chrootDir string) []string {
				ldconfigPath := findHostLdconfig()
				if ldconfigPath == "" {
					t.Skip("ldconfig not found on host")
				}
				populateChrootBase(t, chrootDir, fx)
				// Place benign libcacheonly.so.1 in standard fallback dirs, and malicious
				// libexploit.so (SONAME libcacheonly.so.1) in /opt/evil indexed by /etc/ld.so.cache.
				for _, stdDir := range []string{
					"lib",
					"lib64",
					"usr/lib",
					"usr/lib64",
					"lib/x86_64-linux-gnu",
					"usr/lib/x86_64-linux-gnu",
				} {
					copyRegularFileIntoRoot(t, fx.benignCacheSO, filepath.Join(chrootDir, stdDir, "libcacheonly.so.1"), 0o755)
				}
				copyRegularFileIntoRoot(t, fx.exploitSO, filepath.Join(chrootDir, "opt/evil/libcacheonly.so.1"), 0o755)
				if err := os.WriteFile(filepath.Join(chrootDir, "etc/ld.so.conf"), []byte("/opt/evil\n"), 0o644); err != nil {
					t.Fatal(err)
				}
				if out, err := exec.Command(ldconfigPath, "-r", chrootDir, "-f", "/etc/ld.so.conf", "-C", "/etc/ld.so.cache").CombinedOutput(); err != nil {
					t.Fatalf("ldconfig build poisoned cache: %v\n%s", err, out)
				}
				return []string{"TEST_CHROOT_DIR=" + chrootDir}
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			chrootDir := t.TempDir()
			extraEnv := tc.setup(t, chrootDir)
			runSubtestInUserMountNS(t, tc.name, extraEnv...)
		})
	}
}

func runChrootedExploitCase(t *testing.T, subCase string) {
	t.Helper()
	chrootDir := os.Getenv("TEST_CHROOT_DIR")
	if chrootDir == "" {
		t.Fatal("missing TEST_CHROOT_DIR")
	}
	log := testr.New(t)
	const emptyPreloadInRoot = "/tmp/snapshot-binaries/" + nsmount.BundleEmptyPreload
	const helperInRoot = "/tmp/snapshot-binaries/cuda-checkpoint-helper"
	const cacheProbeInRoot = "/tmp/snapshot-binaries/cache-probe-bin"

	switch subCase {
	case "positive_control_unmasked_preload_fires":
		enterChrootWithProc(t, chrootDir)
		out, err := exec.Command(helperInRoot).CombinedOutput()
		if err != nil {
			t.Fatalf("unmasked helper failed: %v\n%s", err, out)
		}
		if _, err := os.Stat("/tmp/pwned-marker"); err != nil {
			t.Fatalf("expected unmasked /etc/ld.so.preload positive control to create /tmp/pwned-marker: %v", err)
		}

	case "case1_writable_etc_ld_so_preload":
		enterChrootWithProc(t, chrootDir)
		unmask, err := maskLoaderConfigFilesInRoot("/", emptyPreloadInRoot, log)
		if err != nil {
			t.Fatalf("maskLoaderConfigFilesInRoot failed: %v", err)
		}
		// Both existing /etc/ld.so.preload and created 0400 sentinel /etc/ld.so.cache
		// must be active read-only mountpoints that reject concurrent unlink/rename with EBUSY
		// and writes with EROFS.
		for _, p := range []string{"/etc/ld.so.preload", "/etc/ld.so.cache"} {
			if rmErr := os.Remove(p); !errors.Is(rmErr, unix.EBUSY) {
				t.Fatalf("expected EBUSY unlinking bind-masked %s, got %v", p, rmErr)
			}
			if rnErr := os.Rename(p, p+".moved"); !errors.Is(rnErr, unix.EBUSY) {
				t.Fatalf("expected EBUSY renaming bind-masked %s, got %v", p, rnErr)
			}
			if wrErr := os.WriteFile(p, []byte("/libexploit.so\n"), 0o644); !errors.Is(wrErr, unix.EROFS) {
				t.Fatalf("expected EROFS writing bind-masked %s, got %v", p, wrErr)
			}
		}
		execHelperUnderProtection(t, helperInRoot)
		assertNoPwnedMarker(t, "case1 writable /etc/ld.so.preload")
		if err := unmask(); err != nil {
			t.Fatalf("unmask failed: %v", err)
		}
		restored, err := os.ReadFile("/etc/ld.so.preload")
		if err != nil || string(restored) != "/libexploit.so\n" {
			t.Fatalf("restored /etc/ld.so.preload = %q (%v), want /libexploit.so", string(restored), err)
		}
		if _, stErr := os.Lstat("/etc/ld.so.cache"); !errors.Is(stErr, os.ErrNotExist) {
			t.Fatalf("expected created 0400 sentinel /etc/ld.so.cache to be unlinked on unmask, got err=%v", stErr)
		}

	case "case2_ms_rdonly_rootfs_etc_ld_so_preload":
		// Bind-mount chrootDir onto itself and mount writable tmpfs at /tmp before
		// remounting root read-only so helper /tmp/pwned-marker writes would succeed
		// if /etc/ld.so.preload were NOT masked.
		if err := unix.Mount(chrootDir, chrootDir, "", unix.MS_BIND|unix.MS_REC, ""); err != nil {
			t.Fatalf("bind chroot root: %v", err)
		}
		if err := unix.Mount("tmpfs", filepath.Join(chrootDir, "tmp"), "tmpfs", 0, "mode=0755"); err != nil {
			t.Fatalf("mount writable /tmp tmpfs: %v", err)
		}
		// Re-populate /tmp/snapshot-binaries inside the new /tmp tmpfs before remounting / ro.
		if err := os.MkdirAll(filepath.Join(chrootDir, "tmp/snapshot-binaries"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(chrootDir, "tmp/snapshot-binaries", nsmount.BundleEmptyPreload), nil, 0o444); err != nil {
			t.Fatal(err)
		}
		// Stage snapshot-binaries aside before mounting tmpfs over /tmp, then copy it back.
		if err := unix.Unmount(filepath.Join(chrootDir, "tmp"), unix.MNT_DETACH); err != nil {
			t.Fatalf("unmount temp /tmp: %v", err)
		}
		stageDir, err := os.MkdirTemp("", "snap-stage-*")
		if err != nil {
			t.Fatal(err)
		}
		copyRegularFileIntoRoot(t, filepath.Join(chrootDir, "tmp/snapshot-binaries/cuda-checkpoint-helper"), filepath.Join(stageDir, "cuda-checkpoint-helper"), 0o755)
		if err := unix.Mount("tmpfs", filepath.Join(chrootDir, "tmp"), "tmpfs", 0, "mode=0755"); err != nil {
			t.Fatalf("mount writable /tmp tmpfs: %v", err)
		}
		copyRegularFileIntoRoot(t, filepath.Join(stageDir, "cuda-checkpoint-helper"), filepath.Join(chrootDir, "tmp/snapshot-binaries/cuda-checkpoint-helper"), 0o755)
		if err := os.WriteFile(filepath.Join(chrootDir, "tmp/snapshot-binaries", nsmount.BundleEmptyPreload), nil, 0o444); err != nil {
			t.Fatal(err)
		}
		_ = os.RemoveAll(stageDir)

		if err := unix.Mount("/proc", filepath.Join(chrootDir, "proc"), "", unix.MS_BIND|unix.MS_REC, ""); err != nil {
			t.Fatalf("bind /proc: %v", err)
		}
		if err := unix.Mount("/dev/null", filepath.Join(chrootDir, "dev/null"), "", unix.MS_BIND, ""); err != nil {
			t.Fatalf("bind /dev/null: %v", err)
		}
		if err := remountReadOnlyBind(chrootDir); err != nil {
			t.Fatalf("remount root MS_RDONLY: %v", err)
		}
		if err := syscall.Chroot(chrootDir); err != nil {
			t.Fatalf("chroot: %v", err)
		}
		if err := os.Chdir("/"); err != nil {
			t.Fatal(err)
		}

		// Confirm rootfs /etc is genuinely EROFS.
		if err := os.Rename("/etc/ld.so.preload", "/etc/ld.so.preload.test"); !errors.Is(err, unix.EROFS) {
			t.Fatalf("expected EROFS on rename in read-only rootfs, got %v", err)
		}

		unmask, err := maskLoaderConfigFilesInRoot("/", emptyPreloadInRoot, log)
		if err != nil {
			t.Fatalf("maskLoaderConfigFilesInRoot on MS_RDONLY rootfs failed: %v", err)
		}
		execHelperUnderProtection(t, helperInRoot)
		assertNoPwnedMarker(t, "case2 MS_RDONLY /etc/ld.so.preload")
		if err := unmask(); err != nil {
			t.Fatalf("unmask MS_RDONLY bind failed: %v", err)
		}
		restored, err := os.ReadFile("/etc/ld.so.preload")
		if err != nil || string(restored) != "/libexploit.so\n" {
			t.Fatalf("after unmask on MS_RDONLY rootfs, /etc/ld.so.preload = %q (%v)", string(restored), err)
		}

	case "case3_ms_bind_rdonly_subpath_etc_ld_so_preload":
		subSrc := filepath.Join(chrootDir, "opt/subpath-preload")
		subDst := filepath.Join(chrootDir, "etc/ld.so.preload")
		if err := unix.Mount(subSrc, subDst, "", unix.MS_BIND, ""); err != nil {
			t.Fatalf("bind subPath /etc/ld.so.preload: %v", err)
		}
		if err := remountReadOnlyBind(subDst); err != nil {
			t.Fatalf("remount subPath MS_RDONLY: %v", err)
		}
		enterChrootWithProc(t, chrootDir)

		// Confirm rename returns EBUSY on active subPath mountpoint.
		if err := os.Rename("/etc/ld.so.preload", "/etc/ld.so.preload.hold"); !errors.Is(err, unix.EBUSY) {
			t.Fatalf("expected EBUSY on subPath mountpoint rename, got %v", err)
		}

		unmask, err := maskLoaderConfigFilesInRoot("/", emptyPreloadInRoot, log)
		if err != nil {
			t.Fatalf("maskLoaderConfigFilesInRoot on subPath mount failed: %v", err)
		}
		execHelperUnderProtection(t, helperInRoot)
		assertNoPwnedMarker(t, "case3 MS_BIND|MS_RDONLY subPath /etc/ld.so.preload")
		if err := unmask(); err != nil {
			t.Fatalf("unmask subPath overmount failed: %v", err)
		}
		restored, err := os.ReadFile("/etc/ld.so.preload")
		if err != nil || string(restored) != "/libexploit.so\n" {
			t.Fatalf("after unmask on subPath mount, /etc/ld.so.preload = %q (%v)", string(restored), err)
		}

	case "case4_symlinked_etc_to_opt_custom_etc":
		enterChrootWithProc(t, chrootDir)
		// RESOLVE_NO_SYMLINKS|RESOLVE_NO_MAGICLINKS must reject symlinked /etc
		// fail-closed with ELOOP in both maskLoaderConfigFilesInRoot and
		// verifyLoaderConfigFilesMaskedInRoot before any helper executes.
		if _, err := maskLoaderConfigFilesInRoot("/", emptyPreloadInRoot, log); !errors.Is(err, unix.ELOOP) {
			t.Fatalf("expected ELOOP fail-closed on symlinked /etc in maskLoaderConfigFilesInRoot, got %v", err)
		}
		if err := verifyLoaderConfigFilesMaskedInRoot("/", emptyPreloadInRoot); !errors.Is(err, unix.ELOOP) {
			t.Fatalf("expected ELOOP fail-closed on symlinked /etc in verifyLoaderConfigFilesMaskedInRoot, got %v", err)
		}
		assertNoPwnedMarker(t, "case4 symlinked /etc fail-closed")

	case "case5_etc_ld_so_preload_inside_rootfs_diff_tar":
		enterChrootWithProc(t, chrootDir)
		// Layer 1: pure-Go os.OpenRoot tar extraction must NOT execute /tmp/snapshot-binaries/tar
		// or ld-linux inside the container rootfs.
		if err := snapshotruntime.ApplyRootfsDiff("/tmp/ckpt", "/", "/tmp/snapshot-binaries", log); err != nil {
			t.Fatalf("ApplyRootfsDiff failed: %v", err)
		}
		assertNoPwnedMarker(t, "case5 after pure-Go ApplyRootfsDiff")

		// Layer 2: mask newly extracted /etc/ld.so.preload before helper runs.
		unmask, err := maskLoaderConfigFilesInRoot("/", emptyPreloadInRoot, log)
		if err != nil {
			t.Fatalf("maskLoaderConfigFilesInRoot after ApplyRootfsDiff failed: %v", err)
		}
		execHelperUnderProtection(t, helperInRoot)
		assertNoPwnedMarker(t, "case5 helper exec after ApplyRootfsDiff + mask")
		if err := unmask(); err != nil {
			t.Fatalf("unmask failed: %v", err)
		}
		restored, err := os.ReadFile("/etc/ld.so.preload")
		if err != nil || string(restored) != "/libexploit.so\n" {
			t.Fatalf("restored /etc/ld.so.preload = %q (%v)", string(restored), err)
		}

	case "case6_pod_supplied_etc_ld_so_cache":
		enterChrootWithProc(t, chrootDir)
		// Positive control: direct exec WITHOUT --inhibit-cache and WITHOUT masking
		// consults poisoned /etc/ld.so.cache -> loads /opt/evil/libcacheonly.so.1 -> writes /tmp/pwned-marker.
		if out, err := exec.Command(cacheProbeInRoot).CombinedOutput(); err != nil {
			t.Fatalf("unprotected cache-probe-bin failed: %v\n%s", err, out)
		}
		if _, err := os.Stat("/tmp/pwned-marker"); err != nil {
			t.Fatalf("expected poisoned /etc/ld.so.cache positive control to trigger /tmp/pwned-marker: %v", err)
		}
		if err := os.Remove("/tmp/pwned-marker"); err != nil {
			t.Fatal(err)
		}

		// Defense-in-depth check A: CommandWithLoaderInhibitCache (--inhibit-cache) ALONE blocks poisoned /etc/ld.so.cache.
		execHelperUnderProtection(t, cacheProbeInRoot)
		assertNoPwnedMarker(t, "case6 --inhibit-cache alone")

		// Defense-in-depth check B: maskLoaderConfigFilesInRoot ALONE (even for direct execs like criu/ip) blocks poisoned /etc/ld.so.cache.
		unmask, err := maskLoaderConfigFilesInRoot("/", emptyPreloadInRoot, log)
		if err != nil {
			t.Fatalf("maskLoaderConfigFilesInRoot for /etc/ld.so.cache failed: %v", err)
		}
		if out, err := exec.Command(cacheProbeInRoot).CombinedOutput(); err != nil {
			t.Fatalf("direct exec under masked /etc/ld.so.cache failed: %v\n%s", err, out)
		}
		assertNoPwnedMarker(t, "case6 masked /etc/ld.so.cache direct exec")

		// Combined Layer 2 mask + --inhibit-cache.
		execHelperUnderProtection(t, cacheProbeInRoot)
		assertNoPwnedMarker(t, "case6 combined mask + --inhibit-cache")

		if err := unmask(); err != nil {
			t.Fatalf("unmask /etc/ld.so.cache failed: %v", err)
		}
		if st, err := os.Stat("/etc/ld.so.cache"); err != nil || st.Size() == 0 {
			t.Fatalf("expected non-empty /etc/ld.so.cache restored after unmask, got st=%v err=%v", st, err)
		}

	default:
		t.Fatalf("unknown subCase %q", subCase)
	}
}

// Case 7: Pod-supplied fake /usr/local/nvidia/lib64/libcuda.so.1 rejected fail-closed
// by host mountinfo provenance AND nsrestore --expected-libcuda-dev-ino before any helper runs.
func TestCase7FakeLibCUDAMountProvenanceAndExpectedDevInoFailClosed(t *testing.T) {
	const fakePID = 4242
	setupFakeHostProc := func(t *testing.T, mountinfoText string) (hostProcRoot, hostDriverLib, containerRoot string) {
		t.Helper()
		base := t.TempDir()
		hostProcRoot = filepath.Join(base, "host-proc")
		pidDir := filepath.Join(hostProcRoot, strconv.Itoa(fakePID))
		containerRoot = filepath.Join(pidDir, "root")
		if err := os.MkdirAll(filepath.Join(containerRoot, "usr/local/nvidia/lib64"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(pidDir, "mountinfo"), []byte(mountinfoText), 0o644); err != nil {
			t.Fatal(err)
		}
		hostDriverDir := filepath.Join(base, "host-nvidia/lib64")
		if err := os.MkdirAll(hostDriverDir, 0o755); err != nil {
			t.Fatal(err)
		}
		hostDriverLib = filepath.Join(hostDriverDir, "libcuda.so.580.10")
		if err := os.WriteFile(hostDriverLib, []byte("genuine-host-nvidia-driver"), 0o644); err != nil {
			t.Fatal(err)
		}
		return hostProcRoot, hostDriverLib, containerRoot
	}

	t.Run("7a_overlayfs_root_covering_nvidia_lib64_rejected", func(t *testing.T) {
		mountinfoText := "100 1 0:55 / / rw,relatime - overlay overlay rw,upperdir=/upper\n"
		hostProc, hostDriver, containerRoot := setupFakeHostProc(t, mountinfoText)
		if err := os.Link(hostDriver, filepath.Join(containerRoot, "usr/local/nvidia/lib64/libcuda.so.1")); err != nil {
			t.Fatal(err)
		}
		if _, err := inspectHostLibCUDAProvenance(hostProc, fakePID, nil, hostDriver); err == nil {
			t.Fatal("expected overlayfs-backed /usr/local/nvidia/lib64 to fail closed")
		}
	})

	t.Run("7b_writable_nvidia_lib64_mount_rejected", func(t *testing.T) {
		mountinfoText := strings.Join([]string{
			"100 1 0:55 / / rw,relatime - overlay overlay rw",
			"101 100 8:1 /home/kubernetes/bin/nvidia/lib64 /usr/local/nvidia/lib64 rw,nosuid,nodev - ext4 /dev/sda1 rw",
		}, "\n") + "\n"
		hostProc, hostDriver, containerRoot := setupFakeHostProc(t, mountinfoText)
		if err := os.Link(hostDriver, filepath.Join(containerRoot, "usr/local/nvidia/lib64/libcuda.so.1")); err != nil {
			t.Fatal(err)
		}
		if _, err := inspectHostLibCUDAProvenance(hostProc, fakePID, nil, hostDriver); err == nil || !strings.Contains(err.Error(), "writable") {
			t.Fatalf("expected writable /usr/local/nvidia/lib64 to fail closed, got %v", err)
		}
	})

	t.Run("7c_pod_volume_shadowing_nvidia_lib64_or_submount_rejected", func(t *testing.T) {
		mountinfoText := strings.Join([]string{
			"100 1 0:55 / / rw,relatime - overlay overlay rw",
			"101 100 8:1 /var/lib/kubelet/pods/uid-123/volumes/kubernetes.io~secret/spoof /usr/local/nvidia/lib64 ro,relatime - ext4 /dev/sda1 ro",
		}, "\n") + "\n"
		hostProc, hostDriver, containerRoot := setupFakeHostProc(t, mountinfoText)
		if err := os.Link(hostDriver, filepath.Join(containerRoot, "usr/local/nvidia/lib64/libcuda.so.1")); err != nil {
			t.Fatal(err)
		}
		if _, err := inspectHostLibCUDAProvenance(hostProc, fakePID, nil, hostDriver); err == nil || !strings.Contains(err.Error(), "pod volume") {
			t.Fatalf("expected kubelet pod volume mount at /usr/local/nvidia/lib64 to fail closed, got %v", err)
		}

		// SubPath mount directly on /usr/local/nvidia/lib64/libcuda.so.1 over a valid /usr/local/nvidia mount.
		submountText := strings.Join([]string{
			"100 1 0:55 / / rw,relatime - overlay overlay rw",
			"101 100 8:1 /home/kubernetes/bin/nvidia /usr/local/nvidia ro,nosuid,nodev - ext4 /dev/sda1 ro",
			"102 101 8:1 /var/lib/kubelet/pods/uid-123/volumes/kubernetes.io~configmap/evil/libcuda.so.1 /usr/local/nvidia/lib64/libcuda.so.1 ro - ext4 /dev/sda1 ro",
		}, "\n") + "\n"
		hostProc2, hostDriver2, containerRoot2 := setupFakeHostProc(t, submountText)
		if err := os.Link(hostDriver2, filepath.Join(containerRoot2, "usr/local/nvidia/lib64/libcuda.so.1")); err != nil {
			t.Fatal(err)
		}
		if _, err := inspectHostLibCUDAProvenance(hostProc2, fakePID, nil, hostDriver2); err == nil || !strings.Contains(err.Error(), "pod volume") {
			t.Fatalf("expected subPath pod volume over /usr/local/nvidia/lib64/libcuda.so.1 to fail closed, got %v", err)
		}

		// OCI spec pod volume check.
		validMountinfo := strings.Join([]string{
			"100 1 0:55 / / rw,relatime - overlay overlay rw",
			"101 100 8:1 /home/kubernetes/bin/nvidia /usr/local/nvidia ro,nosuid,nodev - ext4 /dev/sda1 ro",
		}, "\n") + "\n"
		hostProc3, hostDriver3, containerRoot3 := setupFakeHostProc(t, validMountinfo)
		if err := os.Link(hostDriver3, filepath.Join(containerRoot3, "usr/local/nvidia/lib64/libcuda.so.1")); err != nil {
			t.Fatal(err)
		}
		badSpec := &specs.Spec{
			Mounts: []specs.Mount{{
				Destination: "/usr/local/nvidia/lib64",
				Source:      "/var/lib/kubelet/pods/uid-999/volumes/kubernetes.io~empty-dir/fake-driver",
				Options:     []string{"rbind", "ro"},
			}},
		}
		if _, err := inspectHostLibCUDAProvenance(hostProc3, fakePID, badSpec, hostDriver3); err == nil {
			t.Fatal("expected OCI spec pod volume on /usr/local/nvidia/lib64 to fail closed")
		}

		// Writable user mounts at /usr and /usr/local MUST NOT trigger a false-positive
		// rejection when /usr/local/nvidia (or /usr/local/nvidia/lib64) is mounted RO on top!
		validLayeredSpec := &specs.Spec{
			Mounts: []specs.Mount{
				{
					Destination: "/usr",
					Source:      "/mnt/custom-usr",
					Options:     []string{"rbind", "rw"},
				},
				{
					Destination: "/usr/local",
					Source:      "/var/lib/kubelet/pods/uid-999/volumes/kubernetes.io~empty-dir/local-tools",
					Options:     []string{"rbind", "rw"},
				},
				{
					Destination: "/usr/local/nvidia",
					Source:      "/home/kubernetes/bin/nvidia",
					Options:     []string{"rbind", "ro", "nosuid", "nodev"},
				},
			},
		}
		if devIno, err := inspectHostLibCUDAProvenance(hostProc3, fakePID, validLayeredSpec, hostDriver3); err != nil || devIno == "" {
			t.Fatalf("expected writable /usr and /usr/local overridden by RO /usr/local/nvidia to pass, got devIno=%q err=%v", devIno, err)
		}

		// Conversely, writable /usr/local WITHOUT a read-only /usr/local/nvidia* mount over it MUST still fail closed!
		unprotectedUsrLocalSpec := &specs.Spec{
			Mounts: []specs.Mount{
				{
					Destination: "/usr/local",
					Source:      "/mnt/writable-usr-local",
					Options:     []string{"rbind", "rw"},
				},
			},
		}
		if _, err := inspectHostLibCUDAProvenance(hostProc3, fakePID, unprotectedUsrLocalSpec, hostDriver3); err == nil {
			t.Fatal("expected writable /usr/local without RO /usr/local/nvidia overmount in OCI spec to fail closed")
		}
	})

	t.Run("7d_fake_libcuda_inode_rejected_before_nsrestore_and_inside_nsrestore", func(t *testing.T) {
		validMountinfo := strings.Join([]string{
			"100 1 0:55 / / rw,relatime - overlay overlay rw",
			"101 100 8:2 /pvc-vol/nvidia/lib64 /usr/local/nvidia/lib64 ro,nosuid,nodev - ext4 /dev/sdb1 ro",
		}, "\n") + "\n"
		hostProc, hostDriver, containerRoot := setupFakeHostProc(t, validMountinfo)
		// Write a DIFFERENT file (different inode!) inside containerRoot/usr/local/nvidia/lib64/libcuda.so.1.
		spoofPath := filepath.Join(containerRoot, "usr/local/nvidia/lib64/libcuda.so.1")
		if err := os.WriteFile(spoofPath, []byte("pod-supplied-malicious-libcuda"), 0o644); err != nil {
			t.Fatal(err)
		}
		if _, err := inspectHostLibCUDAProvenance(hostProc, fakePID, nil, hostDriver); err == nil || !strings.Contains(err.Error(), "does not match host NVIDIA driver") {
			t.Fatalf("expected mismatched (dev, ino) to fail closed in inspectHostLibCUDAProvenance, got %v", err)
		}

		// Also verify Restore() aborts BEFORE MountBundle / execNSRestore when provenance fails!
		origProvenance := verifyHostLibCUDAProvenanceFunc
		origDriverPath := agentDriverLibCUDAPath
		origRefuseMIG := refuseMIGRestoreFunc
		origExec := execNSRestoreFunc
		t.Cleanup(func() {
			verifyHostLibCUDAProvenanceFunc = origProvenance
			agentDriverLibCUDAPath = origDriverPath
			refuseMIGRestoreFunc = origRefuseMIG
			execNSRestoreFunc = origExec
		})

		verifyHostLibCUDAProvenanceFunc = func(_ string, _ int, spec *specs.Spec, drv string) (string, error) {
			return inspectHostLibCUDAProvenance(hostProc, fakePID, spec, drv)
		}
		agentDriverLibCUDAPath = hostDriver
		refuseMIGRestoreFunc = func(context.Context, logr.Logger, int, bool) error { return nil }

		execCalled := false
		execNSRestoreFunc = func(context.Context, logr.Logger, RestoreRequest, *types.RestoreContainerSnapshot, nsmount.MountPoint, string, *pagebroker.CustomStorageExecution) (*RestoreInNamespaceResult, error) {
			execCalled = true
			return &RestoreInNamespaceResult{RestoredPID: 10}, nil
		}

		baseDir := t.TempDir()
		contentUID := "cuda-spoof-uid"
		ctrName := "trainer"
		artifactDir := filepath.Join(baseDir, "artifacts", contentUID, "containers", ctrName)
		if err := os.MkdirAll(artifactDir, 0o755); err != nil {
			t.Fatal(err)
		}
		manifest := types.NewCheckpointManifest(
			contentUID,
			ctrName,
			types.CRIUDumpManifest{ExtMnt: map[string]string{"/": "/"}},
			types.SourcePodManifest{},
			types.OverlayManifest{},
			types.HostManifest{},
		)
		manifest.CUDA = types.CUDAManifest{PIDs: []int{1}, SourceGPUUUIDs: []string{"GPU-1111"}}
		if err := types.WriteManifest(artifactDir, manifest); err != nil {
			t.Fatal(err)
		}

		var mountEvents []string
		mounter := &restoreSourceMounter{events: &mountEvents}
		_, rErr := Restore(context.Background(), &restoreFakeRuntime{}, testr.New(t), RestoreRequest{
			ContentUID:               contentUID,
			BasePath:                 baseDir,
			ContainerID:              "containerd://spoof-ctr",
			ArtifactContainerName:    ctrName,
			DestinationContainerName: ctrName,
			SkipCompatCheck:          true,
		}, mounter)
		if rErr == nil || !strings.Contains(rErr.Error(), "does not match host NVIDIA driver") {
			t.Fatalf("Restore() error = %v, want host NVIDIA driver provenance refusal", rErr)
		}
		if execCalled {
			t.Fatal("execNSRestore must NOT be called when host libcuda provenance fails")
		}
		if len(mountEvents) != 0 {
			t.Fatalf("RestoreMounter must NOT mount source when host libcuda provenance fails, got events=%v", mountEvents)
		}
	})

	t.Run("7e_valid_readonly_host_driver_passes_and_plumbs_expected_dev_ino", func(t *testing.T) {
		validMountinfo := strings.Join([]string{
			"100 1 0:55 / / rw,relatime - overlay overlay rw",
			"101 100 8:1 /home/kubernetes/bin/nvidia /usr/local/nvidia ro,nosuid,nodev - ext4 /dev/sda1 ro",
		}, "\n") + "\n"
		hostProc, hostDriver, containerRoot := setupFakeHostProc(t, validMountinfo)
		// Hardlink the genuine host driver inode into containerRoot/usr/local/nvidia/lib64/libcuda.so.580.10
		// with symlink libcuda.so.1 -> libcuda.so.580.10 (exact GKE COS driver layout).
		realInContainer := filepath.Join(containerRoot, "usr/local/nvidia/lib64/libcuda.so.580.10")
		if err := os.Link(hostDriver, realInContainer); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink("libcuda.so.580.10", filepath.Join(containerRoot, "usr/local/nvidia/lib64/libcuda.so.1")); err != nil {
			t.Fatal(err)
		}

		gotDevIno, err := inspectHostLibCUDAProvenance(hostProc, fakePID, nil, hostDriver)
		if err != nil {
			t.Fatalf("inspectHostLibCUDAProvenance rejected valid host driver mount: %v", err)
		}
		wantPair, err := statRegularDevIno(hostDriver)
		if err != nil {
			t.Fatal(err)
		}
		if gotDevIno != formatDevIno(wantPair) {
			t.Fatalf("gotDevIno = %q, want %q", gotDevIno, formatDevIno(wantPair))
		}
	})
}

// Regression test for live euw4/usc1 Phase 0 finding: nsrestore opens bundled
// ld-linux-x86-64.so.2 and cuda-checkpoint-helper / cuinterpose-coordinator via
// os.Open(...) (O_CLOEXEC) before CRIU restore and invokes them post-CRIU via
// /proc/self/fd/<N>. CommandWithLoaderInhibitCache must duplicate O_CLOEXEC
// /proc/self/fd/<N> descriptors into cmd.ExtraFiles so user-space ld-linux can
// open argv[2] after execve without failing with exit status 127 (ENOENT), and
// close the duplicated parent descriptors cleanly afterwards.
func TestCommandWithLoaderInhibitCacheProcSelfFDCloexec(t *testing.T) {
	gccPath, err := exec.LookPath("gcc")
	if err != nil {
		t.Skipf("gcc not available: %v", err)
	}

	dir := t.TempDir()
	probeC := filepath.Join(dir, "fd_probe.c")
	probeCode := `#include <stdio.h>
int main(int argc, char **argv) {
    printf("ok argc=%d arg1=%s\n", argc, argc > 1 ? argv[1] : "");
    return 0;
}
`
	if err := os.WriteFile(probeC, []byte(probeCode), 0o644); err != nil {
		t.Fatal(err)
	}

	// Discover the host glibc dynamic loader path from a standard dynamic binary.
	nativeBin := filepath.Join(dir, "native_probe")
	if out, err := exec.Command(gccPath, "-O2", "-o", nativeBin, probeC).CombinedOutput(); err != nil {
		t.Fatalf("compile native_probe: %v\n%s", err, out)
	}
	var hostLoader string
	lddOut, err := exec.Command("ldd", nativeBin).CombinedOutput()
	if err != nil {
		t.Fatalf("ldd native_probe: %v\n%s", err, lddOut)
	}
	for field := range strings.FieldsSeq(string(lddOut)) {
		if strings.HasPrefix(field, "/") && strings.Contains(filepath.Base(field), "ld-linux") {
			if _, sErr := os.Stat(field); sErr == nil {
				hostLoader = field
				break
			}
		}
	}
	if hostLoader == "" {
		t.Fatalf("failed to locate host ld-linux in ldd output:\n%s", lddOut)
	}

	// Compile with PT_INTERP=/tmp/snapshot-binaries/libc/ld-linux-x86-64.so.2
	// matching the production bundle binary layout in nsrestore.
	bundledBin := filepath.Join(dir, "bundled_probe")
	if out, err := exec.Command(
		gccPath, "-O2",
		"-Wl,--dynamic-linker,/tmp/snapshot-binaries/libc/ld-linux-x86-64.so.2",
		"-o", bundledBin, probeC,
	).CombinedOutput(); err != nil {
		t.Fatalf("compile bundled_probe: %v\n%s", err, out)
	}

	loaderFile, err := os.Open(hostLoader)
	if err != nil {
		t.Fatal(err)
	}
	defer loaderFile.Close()
	clearPinned := cuda.SetPinnedLoaderFDPath(fmt.Sprintf("/proc/self/fd/%d", loaderFile.Fd()))
	defer clearPinned()

	binFile, err := os.Open(bundledBin)
	if err != nil {
		t.Fatal(err)
	}
	defer binFile.Close()
	binFDPath := fmt.Sprintf("/proc/self/fd/%d", binFile.Fd())

	beforeEntries, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		t.Fatal(err)
	}

	for range 5 {
		cmd, closeCmd := cuda.CommandWithLoaderInhibitCache(context.Background(), binFDPath, "--get-restore-tid")
		out, runErr := cmd.CombinedOutput()
		closeCmd()
		if runErr != nil {
			t.Fatalf("CommandWithLoaderInhibitCache(%s) failed: %v\noutput: %s", binFDPath, runErr, out)
		}
		if got := strings.TrimSpace(string(out)); got != "ok argc=2 arg1=--get-restore-tid" {
			t.Fatalf("unexpected probe output %q", got)
		}
	}

	afterEntries, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		t.Fatal(err)
	}
	if len(afterEntries) != len(beforeEntries) {
		t.Fatalf("parent FD count changed across CommandWithLoaderInhibitCache runs: before=%d after=%d", len(beforeEntries), len(afterEntries))
	}
}

func TestLoaderConfigSymlinkAndMagicLinkFailClosed(t *testing.T) {
	if os.Getenv("HIBERNAUT_LOADER_SYMLINK_SUBTEST") != "1" {
		cmd := exec.Command(os.Args[0], "-test.run=^TestLoaderConfigSymlinkAndMagicLinkFailClosed$", "-test.v")
		cmd.Env = append(os.Environ(), "HIBERNAUT_LOADER_SYMLINK_SUBTEST=1")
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
			t.Fatalf("loader symlink fail-closed subtest failed: %v\n%s", err, out)
		}
		return
	}

	log := testr.New(t)

	setupRoot := func(t *testing.T) (string, string) {
		t.Helper()
		rootDir := t.TempDir()
		if err := os.MkdirAll(filepath.Join(rootDir, "etc"), 0o755); err != nil {
			t.Fatal(err)
		}
		emptyPreload := filepath.Join(t.TempDir(), nsmount.BundleEmptyPreload)
		if err := os.WriteFile(emptyPreload, nil, 0o444); err != nil {
			t.Fatal(err)
		}
		return rootDir, emptyPreload
	}

	t.Run("symlinked /etc/ld.so.preload fails closed with ELOOP", func(t *testing.T) {
		rootDir, emptyPreload := setupRoot(t)
		if err := os.Symlink("/opt/evil.preload", filepath.Join(rootDir, "etc/ld.so.preload")); err != nil {
			t.Fatal(err)
		}
		if _, err := maskLoaderConfigFilesInRoot(rootDir, emptyPreload, log); !errors.Is(err, unix.ELOOP) {
			t.Fatalf("maskLoaderConfigFilesInRoot symlink /etc/ld.so.preload = %v, want ELOOP", err)
		}
		if err := verifyLoaderConfigFilesMaskedInRoot(rootDir, emptyPreload); !errors.Is(err, unix.ELOOP) {
			t.Fatalf("verifyLoaderConfigFilesMaskedInRoot symlink /etc/ld.so.preload = %v, want ELOOP", err)
		}
	})

	t.Run("symlinked /etc/ld.so.cache fails closed with ELOOP and rolls back prior sentinel", func(t *testing.T) {
		rootDir, emptyPreload := setupRoot(t)
		if err := os.Symlink("/proc/self/root/etc/ld.so.cache", filepath.Join(rootDir, "etc/ld.so.cache")); err != nil {
			t.Fatal(err)
		}
		if _, err := maskLoaderConfigFilesInRoot(rootDir, emptyPreload, log); !errors.Is(err, unix.ELOOP) {
			t.Fatalf("maskLoaderConfigFilesInRoot symlink /etc/ld.so.cache = %v, want ELOOP", err)
		}
		// Rollback must have unmounted and unlinked the 0400 sentinel created for etc/ld.so.preload!
		if _, stErr := os.Lstat(filepath.Join(rootDir, "etc/ld.so.preload")); !errors.Is(stErr, os.ErrNotExist) {
			t.Fatalf("expected rollback to remove etc/ld.so.preload sentinel, got %v", stErr)
		}
		if err := verifyLoaderConfigFilesMaskedInRoot(rootDir, emptyPreload); !errors.Is(err, unix.ELOOP) {
			t.Fatalf("verifyLoaderConfigFilesMaskedInRoot symlink /etc/ld.so.cache = %v, want ELOOP", err)
		}
	})

	t.Run("non-regular directory at /etc/ld.so.preload fails closed", func(t *testing.T) {
		rootDir, emptyPreload := setupRoot(t)
		if err := os.MkdirAll(filepath.Join(rootDir, "etc/ld.so.preload"), 0o755); err != nil {
			t.Fatal(err)
		}
		if _, err := maskLoaderConfigFilesInRoot(rootDir, emptyPreload, log); err == nil {
			t.Fatal("expected non-regular directory at /etc/ld.so.preload to fail closed")
		}
	})
}

func TestResumeStoppedProcessTreeWakesSubtreeAndCgroupTasks(t *testing.T) {
	cmd1 := exec.Command("sleep", "30")
	if err := cmd1.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = cmd1.Process.Kill()
		_, _ = cmd1.Process.Wait()
	})
	cmd2 := exec.Command("sleep", "30")
	if err := cmd2.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = cmd2.Process.Kill()
		_, _ = cmd2.Process.Wait()
	})

	pid1 := cmd1.Process.Pid
	pid2 := cmd2.Process.Pid
	if err := unix.Kill(pid1, unix.SIGSTOP); err != nil {
		t.Fatal(err)
	}
	if err := unix.Kill(pid2, unix.SIGSTOP); err != nil {
		t.Fatal(err)
	}

	procState := func(pid int) byte {
		raw, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
		if err != nil {
			return 0
		}
		idx := strings.LastIndexByte(string(raw), ')')
		if idx < 0 || idx+2 >= len(raw) {
			return 0
		}
		rest := strings.TrimSpace(string(raw[idx+1:]))
		if rest == "" {
			return 0
		}
		return rest[0]
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if procState(pid1) == 'T' && procState(pid2) == 'T' {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if procState(pid1) != 'T' || procState(pid2) != 'T' {
		t.Fatalf("expected pids to reach T state, got %c and %c", procState(pid1), procState(pid2))
	}

	fakeCg := t.TempDir()
	if err := os.WriteFile(filepath.Join(fakeCg, "cgroup.procs"), fmt.Appendf(nil, "%d\n", pid2), 0o644); err != nil {
		t.Fatal(err)
	}

	resumeStoppedProcessTree("/proc", fakeCg, pid1, []int{pid1}, logr.Discard())

	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if procState(pid1) != 'T' && procState(pid2) != 'T' {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("expected stopped tasks to resume from T state, got %c and %c", procState(pid1), procState(pid2))
}

func TestRC10SEC2VerifySafeReadOnlyRootOnLoaderEROFS(t *testing.T) {
	origOpen := openLoaderConfigMountInfoFunc
	t.Cleanup(func() { openLoaderConfigMountInfoFunc = origOpen })

	tests := []struct {
		name      string
		rootDir   string
		mountInfo string
		selfMasks map[string]bool
		wantErr   string
	}{
		{
			name:    "allows EROFS when / is ro and only harmless /etc/hosts + /etc/resolv.conf mounts exist",
			rootDir: "/",
			mountInfo: `100 80 0:50 / / ro,relatime - overlay overlay ro,lowerdir=/l
101 100 8:1 /pods/hosts /etc/hosts rw,relatime - ext4 /dev/sda1 rw
102 100 8:1 /pods/resolv.conf /etc/resolv.conf rw,relatime - ext4 /dev/sda1 rw
103 100 0:51 /empty-preload /etc/ld.so.preload ro,nosuid,nodev,noexec - tmpfs tmpfs ro
`,
			selfMasks: map[string]bool{"/etc/ld.so.preload": true},
			wantErr:   "",
		},
		{
			name:    "refuses EROFS when root / is writable",
			rootDir: "/",
			mountInfo: `100 80 0:50 / / rw,relatime - overlay overlay rw,lowerdir=/l,upperdir=/u,workdir=/w
101 100 8:1 /pods/hosts /etc/hosts rw,relatime - ext4 /dev/sda1 rw
`,
			wantErr: "writable",
		},
		{
			name:    "refuses EROFS when / is ro but /etc is a separate mount point",
			rootDir: "/",
			mountInfo: `100 80 0:50 / / ro,relatime - overlay overlay ro,lowerdir=/l
101 100 0:60 / /etc ro,relatime - tmpfs tmpfs rw
`,
			wantErr: "separate mount \"/etc\"",
		},
		{
			name:    "refuses EROFS when / is ro but /etc/ld.so.cache or /etc/ld.so.conf.d is a separate mount",
			rootDir: "/",
			mountInfo: `100 80 0:50 / / ro,relatime - overlay overlay ro,lowerdir=/l
101 100 0:60 / /etc/ld.so.conf.d ro,relatime - tmpfs tmpfs rw
`,
			wantErr: "separate mount \"/etc/ld.so.conf.d\"",
		},
		{
			name:    "non-slash rootDir allows ro root without /etc mount and refuses separate /etc mount",
			rootDir: "/host/proc/42/root",
			mountInfo: `100 80 0:50 / /host/proc/42/root ro,relatime - overlay overlay ro,lowerdir=/l
101 100 0:60 / /host/proc/42/root/etc/ld.so.preload ro,relatime - tmpfs tmpfs rw
`,
			wantErr: "separate mount \"/etc/ld.so.preload\"",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			openLoaderConfigMountInfoFunc = func() (io.ReadCloser, error) {
				return io.NopCloser(strings.NewReader(tc.mountInfo)), nil
			}
			err := verifySafeReadOnlyRootOnLoaderEROFS(tc.rootDir, tc.selfMasks)
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("verifySafeReadOnlyRootOnLoaderEROFS(%q) unexpected error: %v", tc.rootDir, err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("verifySafeReadOnlyRootOnLoaderEROFS(%q) = %v, want error containing %q", tc.rootDir, err, tc.wantErr)
			}
		})
	}
}
