// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// Modifications Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

package cuda

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"golang.org/x/sys/unix"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	resourcev1 "k8s.io/api/resource/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
	podresourcesv1 "k8s.io/kubelet/pkg/apis/podresources/v1"

	"github.com/ai-dynamo/snapshot/api/compat"
)

func TestResolveVisibleGPUsPreservesCompatibilityMetadata(t *testing.T) {
	const uuid = "GPU-aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
	dir := t.TempDir()
	script := "#!/bin/sh\ncase \"$*\" in\n" +
		"*uuid,name,driver_version*) echo '" + uuid + ", NVIDIA B200, 595.58.03';;\n" +
		"*) echo '" + uuid + "';;\nesac\n"
	if err := os.WriteFile(filepath.Join(dir, "nvidia-smi"), []byte(script), 0755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	got, err := resolveSelectedGPUs(context.Background(), "7")
	want := compat.GPUInfo{
		DriverVersion: "595.58.03",
		Devices:       []compat.GPUDevice{{UUID: uuid, ProductName: "NVIDIA B200"}},
	}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("GPU metadata = %#v, %v; want %#v", got, err, want)
	}
}

func TestDisabledLegacySelectionUsesOnlyContainerVisibility(t *testing.T) {
	for _, value := range []string{"", "none", "void"} {
		for _, visible := range []string{"", "GPU-cdi, NVIDIA B200, 595.58.03"} {
			t.Run(value+"/"+visible, func(t *testing.T) {
				var devs map[uint32]uint32
				if visible != "" {
					devs = map[uint32]uint32{0: 0}
				}
				procRoot := setupFakeContainerDevAndNvidiaSMI(t, 42, devs, nil, fmt.Sprintf("printf '%%s\\n' '%s'\n", visible))
				// No Kubernetes or PodResources client: an allocation fallback
				// would fail instead of returning the container's actual view.
				got, err := DiscoverGPUs(context.Background(), nil, "", "", "", procRoot, 42,
					[]string{"NVIDIA_VISIBLE_DEVICES=" + value}, logr.Discard())
				if err != nil || !reflect.DeepEqual(got, parseNvidiaSmiGPUs(visible)) {
					t.Fatalf("container discovery = %#v, %v", got, err)
				}
			})
		}
	}
}

func TestSelectionLookupHonorsDeadline(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "nvidia-smi"), []byte("#!/bin/sh\nexec sleep 30\n"), 0755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	start := time.Now()
	if _, err := resolveSelectedGPUs(ctx, "0"); err == nil {
		t.Fatal("stalled lookup succeeded")
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("lookup ignored deadline: %s", elapsed)
	}
}

func TestVisibleDevicesValueUsesLastAssignment(t *testing.T) {
	got := VisibleDevicesValue([]string{"NVIDIA_VISIBLE_DEVICES=0", "NVIDIA_VISIBLE_DEVICES="})
	if got == nil || *got != "" {
		t.Fatalf("selection = %v, want explicitly empty", got)
	}
	if VisibleDevicesValue(nil) != nil {
		t.Fatal("absent selection became explicit")
	}
}

func TestResolveDevicePathsValidatesPhysicalMinor(t *testing.T) {
	root := t.TempDir()
	infoDir := filepath.Join(root, "driver/nvidia/gpus/0000:41:00.0")
	deviceDir := filepath.Join(root, "100/root/dev")
	for _, dir := range []string{infoDir, deviceDir} {
		if err := os.MkdirAll(dir, 0755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(infoDir, "information"),
		[]byte("GPU UUID: GPU-A\nDevice Minor: 7\n"), 0644); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(deviceDir, "nvidia7")
	if err := unix.Mknod(path, unix.S_IFCHR|0600, int(unix.Mkdev(195, 7))); err != nil {
		if errors.Is(err, unix.EPERM) {
			t.Skip("requires permission to create a test character device")
		}
		t.Fatal(err)
	}
	got, err := ResolveDevicePaths(root, 100, []string{"GPU-A"})
	if err != nil || got["GPU-A"] != "/dev/nvidia7" {
		t.Fatalf("paths = %v, error = %v", got, err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, nil, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := ResolveDevicePaths(root, 100, []string{"GPU-A"}); err == nil {
		t.Fatal("accepted a regular file in place of the allocated GPU")
	}
}

func TestResolveVisibleDevices(t *testing.T) {
	dir := t.TempDir()
	const a = "GPU-11111111-1111-1111-1111-111111111111"
	const b = "GPU-22222222-2222-2222-2222-222222222222"
	script := "#!/bin/sh\ncase \"$2\" in\n0|" + a + ") echo " + a + ";;\n2|" + b + ") echo " + b + ";;\n*) exit 1;;\nesac\n"
	if err := os.WriteFile(filepath.Join(dir, "nvidia-smi"), []byte(script), 0755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir)
	for _, tc := range []struct {
		value   string
		want    []string
		wantErr bool
	}{
		{"0,2", []string{a, b}, false},
		{b + "," + a, []string{b, a}, false},
		{"0," + a, nil, true},
		{"MIG-invalid", nil, true},
	} {
		t.Run(tc.value, func(t *testing.T) {
			gpus, err := resolveSelectedGPUs(context.Background(), tc.value)
			got := GPUUUIDs(gpus)
			if (err != nil) != tc.wantErr {
				t.Fatalf("error = %v", err)
			}
			if !tc.wantErr && !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("UUIDs = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestParseNvidiaSmiGPUs(t *testing.T) {
	tests := []struct {
		name   string
		output string
		want   compat.GPUInfo
	}{
		{
			name:   "two GPUs on one driver",
			output: "GPU-aaa, NVIDIA A100-SXM4-40GB, 580.65.06\nGPU-bbb, NVIDIA A100-SXM4-40GB, 580.65.06\n",
			want: compat.GPUInfo{
				DriverVersion: "580.65.06",
				Devices: []compat.GPUDevice{
					{UUID: "GPU-aaa", ProductName: "NVIDIA A100-SXM4-40GB"},
					{UUID: "GPU-bbb", ProductName: "NVIDIA A100-SXM4-40GB"},
				},
			},
		},
		{
			// The device map is built from UUIDs, so a row that loses its model
			// still has to count as a GPU.
			name:   "a row without a model still reports its GPU",
			output: "GPU-aaa\nGPU-bbb, NVIDIA H100 80GB HBM3, 580.65.06\n",
			want: compat.GPUInfo{
				DriverVersion: "580.65.06",
				Devices: []compat.GPUDevice{
					{UUID: "GPU-aaa"},
					{UUID: "GPU-bbb", ProductName: "NVIDIA H100 80GB HBM3"},
				},
			},
		},
		{
			name:   "blank lines are not GPUs",
			output: "\n\nGPU-aaa, NVIDIA L4, 580.65.06\n\n",
			want: compat.GPUInfo{
				DriverVersion: "580.65.06",
				Devices:       []compat.GPUDevice{{UUID: "GPU-aaa", ProductName: "NVIDIA L4"}},
			},
		},
		{
			name:   "rows without UUIDs are not GPUs",
			output: ", NVIDIA L4, 580.65.06\nGPU-aaa, NVIDIA L4, 580.65.06\n",
			want: compat.GPUInfo{
				DriverVersion: "580.65.06",
				Devices:       []compat.GPUDevice{{UUID: "GPU-aaa", ProductName: "NVIDIA L4"}},
			},
		},
		{
			name:   "unsupported values are unknown env",
			output: "N/A, NVIDIA L4, 580.65.06\nGPU-aaa, N/A, N/A\nGPU-bbb, [Not Supported], Not Supported\n",
			want: compat.GPUInfo{
				Devices: []compat.GPUDevice{
					{UUID: "GPU-aaa"},
					{UUID: "GPU-bbb"},
				},
			},
		},
		{
			name:   "a node with no GPUs reports nothing",
			output: "\n",
			want:   compat.GPUInfo{},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := parseNvidiaSmiGPUs(tc.output); !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("parseNvidiaSmiGPUs() = %#v, want %#v", got, tc.want)
			}
		})
	}
}

func setupFakeContainerDevAndNvidiaSMI(
	t *testing.T,
	pid int,
	ordinalToMinor map[uint32]uint32,
	migCapMinors []uint32,
	smiBody string,
) string {
	t.Helper()

	procRoot := t.TempDir()
	devDir := filepath.Join(procRoot, strconv.Itoa(pid), "root/dev")
	if err := os.MkdirAll(devDir, 0o755); err != nil {
		t.Fatalf("mkdir fake container /dev: %v", err)
	}

	fakeStats := make(map[string]unix.Stat_t)
	for ord, minor := range ordinalToMinor {
		p := filepath.Join(devDir, fmt.Sprintf("nvidia%d", ord))
		if err := os.WriteFile(p, nil, 0o600); err != nil {
			t.Fatalf("touch fake %s: %v", p, err)
		}
		fakeStats[p] = unix.Stat_t{
			Mode: unix.S_IFCHR | 0o600,
			Rdev: unix.Mkdev(nvidiaDeviceMajor, minor),
		}
	}
	if len(migCapMinors) > 0 {
		capsDir := filepath.Join(devDir, "nvidia-caps")
		if err := os.MkdirAll(capsDir, 0o755); err != nil {
			t.Fatalf("mkdir fake nvidia-caps: %v", err)
		}
		for _, capMinor := range migCapMinors {
			p := filepath.Join(capsDir, fmt.Sprintf("nvidia-cap%d", capMinor))
			if err := os.WriteFile(p, nil, 0o600); err != nil {
				t.Fatalf("touch fake %s: %v", p, err)
			}
			fakeStats[p] = unix.Stat_t{
				Mode: unix.S_IFCHR | 0o600,
				Rdev: unix.Mkdev(235, capMinor),
			}
		}
	}

	origLstat := lstatDeviceNode
	lstatDeviceNode = func(path string, st *unix.Stat_t) error {
		if fake, ok := fakeStats[path]; ok {
			*st = fake
			return nil
		}
		return origLstat(path, st)
	}
	t.Cleanup(func() { lstatDeviceNode = origLstat })

	binDir := t.TempDir()
	// Poison nsenter to prove host-side discovery never enters container namespaces (X-GPU-2).
	if err := os.WriteFile(
		filepath.Join(binDir, "nsenter"),
		[]byte("#!/bin/sh\necho 'SECURITY VIOLATION: nsenter invoked' >&2\nexit 99\n"),
		0o755,
	); err != nil {
		t.Fatalf("write poison nsenter: %v", err)
	}

	t.Setenv("HIBERNAUT_TEST_SECRET", "top-secret-agent-token")
	t.Setenv("LD_PRELOAD", "/tmp/evil.so")
	t.Setenv("LD_LIBRARY_PATH", "/tmp/evil_lib")
	smiScript := "#!/bin/sh\nset -eu\n" +
		"if [ -n \"${HIBERNAUT_TEST_SECRET:-}\" ] || [ -n \"${LD_PRELOAD:-}\" ]; then\n" +
		"  echo 'unsanitized environment leaked into nvidia-smi' >&2\n" +
		"  exit 98\n" +
		"fi\n" +
		"if [ \"${LD_LIBRARY_PATH:-}\" != \"" + trustedNvidiaSMILibraryPath + "\" ]; then\n" +
		"  echo \"unexpected LD_LIBRARY_PATH=${LD_LIBRARY_PATH:-}\" >&2\n" +
		"  exit 97\n" +
		"fi\n" +
		smiBody
	if err := os.WriteFile(filepath.Join(binDir, "nvidia-smi"), []byte(smiScript), 0o755); err != nil {
		t.Fatalf("write fake nvidia-smi: %v", err)
	}
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))
	return procRoot
}

func TestRunHostNvidiaSMISanitizesEnvAndNeverCallsNsenter(t *testing.T) {
	_ = setupFakeContainerDevAndNvidiaSMI(t, 42, nil, nil, `
test "$#" = 2
test "$1" = "-i"
test "$2" = "0"
printf 'raw output\n'
`)

	got, err := runHostNvidiaSMI(context.Background(), 42, "-i", "0")
	if err != nil {
		t.Fatalf("runHostNvidiaSMI: %v", err)
	}
	if string(got) != "raw output\n" {
		t.Fatalf("runHostNvidiaSMI() = %q, want the command's stdout unchanged", got)
	}
}

func TestRunHostNvidiaSMIReturnsCommandFailure(t *testing.T) {
	_ = setupFakeContainerDevAndNvidiaSMI(t, 42, nil, nil, "exit 17\n")

	_, err := runHostNvidiaSMI(context.Background(), 42, "-L")
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) || exitErr.ExitCode() != 17 || !strings.Contains(err.Error(), "pid 42") {
		t.Fatalf("runHostNvidiaSMI error = %v, want exit status 17 wrapped with pid 42", err)
	}
}

func TestDiscoverVisibleGPUs(t *testing.T) {
	procRoot := setupFakeContainerDevAndNvidiaSMI(t, 42, map[uint32]uint32{0: 5, 1: 2}, nil, `
test "$#" = 2
test "$1" = "--query-gpu=gpu_uuid,name,driver_version"
test "$2" = "--format=csv,noheader"
printf '%s\n' \
  'GPU-0, NVIDIA H100, 580.65.06' \
  'GPU-2, NVIDIA H100, 580.65.06' \
  'GPU-5, NVIDIA H100, 580.65.06'
`)
	for _, spec := range []struct {
		slot  string
		uuid  string
		minor int
	}{
		{"0000:01:00.0", "GPU-0", 0},
		{"0000:02:00.0", "GPU-2", 2},
		{"0000:05:00.0", "GPU-5", 5},
	} {
		infoDir := filepath.Join(procRoot, "driver/nvidia/gpus", spec.slot)
		if err := os.MkdirAll(infoDir, 0o755); err != nil {
			t.Fatal(err)
		}
		info := fmt.Sprintf("GPU UUID: %s\nDevice Minor: %d\n", spec.uuid, spec.minor)
		if err := os.WriteFile(filepath.Join(infoDir, "information"), []byte(info), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	// Inject a symlink and a regular file under container /dev to verify Lstat + S_IFCHR rejection.
	devDir := filepath.Join(procRoot, "42/root/dev")
	if err := os.Symlink("/etc/passwd", filepath.Join(devDir, "nvidia2")); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(devDir, "nvidia3"), []byte("fake"), 0o644); err != nil {
		t.Fatal(err)
	}

	got, err := DiscoverVisibleGPUs(context.Background(), procRoot+"/", 42, nvidiaSMITimeout)
	if err != nil {
		t.Fatalf("DiscoverVisibleGPUs: %v", err)
	}
	want := compat.GPUInfo{
		DriverVersion: "580.65.06",
		Devices: []compat.GPUDevice{
			{UUID: "GPU-5", ProductName: "NVIDIA H100"},
			{UUID: "GPU-2", ProductName: "NVIDIA H100"},
		},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("DiscoverVisibleGPUs() = %#v, want %#v", got, want)
	}
}

func TestDiscoverVisibleGPUsReturnCommandFailure(t *testing.T) {
	procRoot := setupFakeContainerDevAndNvidiaSMI(t, 42, map[uint32]uint32{0: 0}, nil, "exit 17\n")

	_, err := DiscoverVisibleGPUs(context.Background(), procRoot, 42, nvidiaSMITimeout)
	if err == nil {
		t.Fatal("DiscoverVisibleGPUs succeeded after host nvidia-smi failed")
	}
	if !strings.Contains(err.Error(), "pid 42") {
		t.Fatalf("DiscoverVisibleGPUs error = %q, want pid", err)
	}
}

func TestParseNvidiaSmiMIGSlices(t *testing.T) {
	tests := []struct {
		name   string
		output string
		want   []string
	}{
		{
			name:   "a whole GPU is no slice",
			output: "GPU 0: NVIDIA H100 80GB HBM3 (UUID: GPU-5c89852c-d268-c3f3-1b07-005d5ae1dc3f)\n",
		},
		{
			name: "a slice nested under its card",
			output: "GPU 0: NVIDIA A100-SXM4-40GB (UUID: GPU-5c89852c-d268-c3f3-1b07-005d5ae1dc3f)\n" +
				"  MIG 1g.5gb      Device  0: (UUID: MIG-c6d4f1ef-42e4-5de3-91c7-45d71c87eb3f)\n",
			want: []string{"1g.5gb MIG-c6d4f1ef-42e4-5de3-91c7-45d71c87eb3f"},
		},
		{
			name: "every slice of every card",
			output: "GPU 0: NVIDIA A100-SXM4-40GB (UUID: GPU-5c89852c-d268-c3f3-1b07-005d5ae1dc3f)\n" +
				"  MIG 3g.20gb     Device  0: (UUID: MIG-11111111-2222-3333-4444-555555555555)\n" +
				"  MIG 1g.5gb      Device  1: (UUID: MIG-66666666-7777-8888-9999-000000000000)\n" +
				"GPU 1: NVIDIA A100-SXM4-40GB (UUID: GPU-0d1a5b2c-3e4f-5a6b-7c8d-9e0f1a2b3c4d)\n",
			want: []string{
				"3g.20gb MIG-11111111-2222-3333-4444-555555555555",
				"1g.5gb MIG-66666666-7777-8888-9999-000000000000",
			},
		},
		{
			name: "the R450 UUID form",
			output: "GPU 0: A100-SXM4-40GB (UUID: GPU-5c89852c-d268-c3f3-1b07-005d5ae1dc3f)\n" +
				"  MIG 1g.5gb Device 0: (UUID: MIG-GPU-5c89852c-d268-c3f3-1b07-005d5ae1dc3f/7/0)\n",
			want: []string{"1g.5gb MIG-GPU-5c89852c-d268-c3f3-1b07-005d5ae1dc3f/7/0"},
		},
		{
			name:   "a slice line without a UUID is still a slice",
			output: "  MIG 1g.5gb      Device  0:\n",
			want:   []string{"MIG 1g.5gb Device 0:"},
		},
		{
			name:   "no devices",
			output: "\n",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := parseNvidiaSmiMIGSlices(tc.output); !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("parseNvidiaSmiMIGSlices() = %#v, want %#v", got, tc.want)
			}
		})
	}
}

func TestDiscoverMIGSlices(t *testing.T) {
	procRoot := setupFakeContainerDevAndNvidiaSMI(t, 42, nil, []uint32{13}, `
test "$#" = 1
test "$1" = "-L"
printf '%s\n' 'GPU 0: NVIDIA A100-SXM4-40GB (UUID: GPU-00000000-0000-0000-0000-000000000000)'
printf '%s\n' '  MIG 3g.20gb     Device  0: (UUID: MIG-aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa)'
printf '%s\n' 'GPU 1: NVIDIA A100-SXM4-40GB (UUID: GPU-5c89852c-d268-c3f3-1b07-005d5ae1dc3f)'
printf '%s\n' '  MIG 1g.5gb      Device  0: (UUID: MIG-c6d4f1ef-42e4-5de3-91c7-45d71c87eb3f)'
`)
	capsInfoDir := filepath.Join(procRoot, "driver/nvidia-caps")
	if err := os.MkdirAll(capsInfoDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(
		filepath.Join(capsInfoDir, "mig-minors"),
		[]byte("gpu0/gi1/access 11\ngpu1/gi2/access 13\n"),
		0o644,
	); err != nil {
		t.Fatal(err)
	}

	got, err := DiscoverMIGSlices(context.Background(), procRoot+"/", 42)
	if err != nil {
		t.Fatalf("DiscoverMIGSlices: %v", err)
	}
	want := []string{"1g.5gb MIG-c6d4f1ef-42e4-5de3-91c7-45d71c87eb3f"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("DiscoverMIGSlices() = %#v, want %#v", got, want)
	}
}

func TestDiscoverMIGSlicesReturnsCommandFailure(t *testing.T) {
	procRoot := setupFakeContainerDevAndNvidiaSMI(t, 42, map[uint32]uint32{0: 0}, nil, "exit 17\n")

	if _, err := DiscoverMIGSlices(context.Background(), procRoot, 42); err == nil || !strings.Contains(err.Error(), "pid 42") {
		t.Fatalf("DiscoverMIGSlices error = %v, want the host nvidia-smi failure for pid 42", err)
	}
}

func TestBuildDeviceMap(t *testing.T) {
	tests := []struct {
		name    string
		source  []string
		target  []string
		want    string
		wantErr bool
	}{
		{
			name:   "single GPU",
			source: []string{"GPU-aaa"},
			target: []string{"GPU-bbb"},
			want:   "GPU-aaa=GPU-bbb",
		},
		{
			name:   "single GPU identity returns no map",
			source: []string{"GPU-aaa"},
			target: []string{"GPU-aaa"},
			want:   "",
		},
		{
			name:   "multiple GPUs",
			source: []string{"GPU-aaa", "GPU-bbb"},
			target: []string{"GPU-ccc", "GPU-ddd"},
			want:   "GPU-aaa=GPU-ccc,GPU-bbb=GPU-ddd",
		},
		{
			name:   "multiple GPU identity returns no map",
			source: []string{"GPU-aaa", "GPU-bbb"},
			target: []string{"GPU-bbb", "GPU-aaa"},
			want:   "",
		},
		{
			name:    "mismatched lengths",
			source:  []string{"GPU-aaa", "GPU-bbb"},
			target:  []string{"GPU-ccc"},
			wantErr: true,
		},
		{
			name:    "both empty",
			source:  []string{},
			target:  []string{},
			wantErr: true,
		},
		{
			name:    "source empty target non-empty",
			source:  []string{},
			target:  []string{"GPU-aaa"},
			wantErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := BuildDeviceMap(tc.source, tc.target, logr.Discard())
			if tc.wantErr {
				if err == nil {
					t.Errorf("expected error, got %q", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got != tc.want {
				t.Errorf("got %q, want %q", got, tc.want)
			}
		})
	}
}

type testPodResourcesServer struct {
	podresourcesv1.UnimplementedPodResourcesListerServer
	resp *podresourcesv1.ListPodResourcesResponse
}

func (s *testPodResourcesServer) List(context.Context, *podresourcesv1.ListPodResourcesRequest) (*podresourcesv1.ListPodResourcesResponse, error) {
	return s.resp, nil
}

func (s *testPodResourcesServer) GetAllocatableResources(context.Context, *podresourcesv1.AllocatableResourcesRequest) (*podresourcesv1.AllocatableResourcesResponse, error) {
	return nil, status.Error(codes.Unimplemented, "not implemented in test")
}

func (s *testPodResourcesServer) Get(context.Context, *podresourcesv1.GetPodResourcesRequest) (*podresourcesv1.GetPodResourcesResponse, error) {
	return nil, status.Error(codes.Unimplemented, "not implemented in test")
}

func installTestPodResourcesServer(t *testing.T, resp *podresourcesv1.ListPodResourcesResponse) {
	socketDir := t.TempDir()
	socketPath := filepath.Join(socketDir, "kubelet.sock")

	listener, err := net.Listen("unix", socketPath)
	if err != nil {
		t.Fatalf("listen unix socket: %v", err)
	}

	server := grpc.NewServer()
	podresourcesv1.RegisterPodResourcesListerServer(server, &testPodResourcesServer{
		resp: resp,
	})

	go func() {
		if serveErr := server.Serve(listener); serveErr != nil {
			if errors.Is(serveErr, grpc.ErrServerStopped) || strings.Contains(serveErr.Error(), "use of closed network connection") {
				return
			}
			t.Errorf("serve test pod-resources gRPC server: %v", serveErr)
		}
	}()
	t.Cleanup(server.Stop)
	t.Cleanup(func() {
		_ = listener.Close()
	})

	previousSocketPath := podResourcesSocketPath
	podResourcesSocketPath = socketPath
	t.Cleanup(func() {
		podResourcesSocketPath = previousSocketPath
	})
}

func TestGetPodGPUUUIDs(t *testing.T) {
	installTestPodResourcesServer(t, &podresourcesv1.ListPodResourcesResponse{
		PodResources: []*podresourcesv1.PodResources{
			{
				Name:      "other-pod",
				Namespace: "default",
				Containers: []*podresourcesv1.ContainerResources{
					{
						Name: "main",
						Devices: []*podresourcesv1.ContainerDevices{
							{
								ResourceName: nvidiaGPUResource,
								DeviceIds:    []string{"GPU-ignore"},
							},
						},
					},
				},
			},
			{
				Name:      "test-pod",
				Namespace: "default",
				Containers: []*podresourcesv1.ContainerResources{
					{
						Name: "sidecar",
						Devices: []*podresourcesv1.ContainerDevices{
							{
								ResourceName: nvidiaGPUResource,
								DeviceIds:    []string{"GPU-sidecar"},
							},
						},
					},
					{
						Name: "main",
						Devices: []*podresourcesv1.ContainerDevices{
							{
								ResourceName: nvidiaGPUResource,
								DeviceIds:    []string{"GPU-a", "GPU-b"},
							},
							{
								ResourceName: "example.com/fpga",
								DeviceIds:    []string{"FPGA-ignore"},
							},
							{
								ResourceName: nvidiaGPUResource,
								DeviceIds:    []string{"GPU-c"},
							},
						},
					},
				},
			},
		},
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	got, err := GetPodGPUUUIDs(ctx, "test-pod", "default", "main")
	if err != nil {
		t.Fatalf("GetPodGPUUUIDs: %v", err)
	}

	want := []string{"GPU-a", "GPU-b", "GPU-c"}
	if len(got) != len(want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("got %v, want %v", got, want)
		}
	}
}

func TestListAllPodGPUUUIDs(t *testing.T) {
	installTestPodResourcesServer(t, &podresourcesv1.ListPodResourcesResponse{
		PodResources: []*podresourcesv1.PodResources{
			{
				Name:      "pod-a",
				Namespace: "ns1",
				Containers: []*podresourcesv1.ContainerResources{
					{
						Name: "trainer",
						Devices: []*podresourcesv1.ContainerDevices{
							{ResourceName: nvidiaGPUResource, DeviceIds: []string{"GPU-a"}},
							{ResourceName: "example.com/fpga", DeviceIds: []string{"FPGA-0"}},
						},
					},
				},
			},
			{
				Name:      "pod-b",
				Namespace: "ns2",
				Containers: []*podresourcesv1.ContainerResources{
					{
						Name: "sidecar",
						Devices: []*podresourcesv1.ContainerDevices{
							{ResourceName: nvidiaGPUResource, DeviceIds: []string{"GPU-b1"}},
						},
					},
					{
						Name: "trainer",
						Devices: []*podresourcesv1.ContainerDevices{
							{ResourceName: nvidiaGPUResource, DeviceIds: []string{"GPU-b2", "GPU-b3"}},
						},
					},
				},
			},
			{
				Name:      "cpu-pod",
				Namespace: "ns1",
				Containers: []*podresourcesv1.ContainerResources{
					{Name: "app"},
				},
			},
		},
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	got, err := ListAllPodGPUUUIDs(ctx)
	if err != nil {
		t.Fatalf("ListAllPodGPUUUIDs: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("expected 2 GPU pods in allocation map, got %d: %#v", len(got), got)
	}
	if !reflect.DeepEqual(got["ns1/pod-a"].ByContainer["trainer"], []string{"GPU-a"}) {
		t.Fatalf("ns1/pod-a trainer = %v, want [GPU-a]", got["ns1/pod-a"].ByContainer["trainer"])
	}
	if !reflect.DeepEqual(got["ns2/pod-b"].ByContainer["trainer"], []string{"GPU-b2", "GPU-b3"}) {
		t.Fatalf("ns2/pod-b trainer = %v, want [GPU-b2 GPU-b3]", got["ns2/pod-b"].ByContainer["trainer"])
	}
	if !reflect.DeepEqual(got["ns2/pod-b"].AllUUIDs, []string{"GPU-b1", "GPU-b2", "GPU-b3"}) {
		t.Fatalf("ns2/pod-b AllUUIDs = %v, want [GPU-b1 GPU-b2 GPU-b3]", got["ns2/pod-b"].AllUUIDs)
	}
}

func TestDiscoverGPUUUIDsUsesPodResourcesForClassicPod(t *testing.T) {
	installTestPodResourcesServer(t, &podresourcesv1.ListPodResourcesResponse{
		PodResources: []*podresourcesv1.PodResources{
			{
				Name:      "test-pod",
				Namespace: "default",
				Containers: []*podresourcesv1.ContainerResources{
					{
						Name: "main",
						Devices: []*podresourcesv1.ContainerDevices{
							{
								ResourceName: nvidiaGPUResource,
								DeviceIds:    []string{"GPU-a", "GPU-b"},
							},
						},
					},
				},
			},
		},
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	got, err := DiscoverGPUUUIDs(
		ctx,
		nil,
		"test-pod",
		"default",
		"main",
		"/proc",
		123,
		logr.Discard(),
	)
	if err != nil {
		t.Fatalf("DiscoverGPUUUIDs: %v", err)
	}

	want := []string{"GPU-a", "GPU-b"}
	if len(got) != len(want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("got %v, want %v", got, want)
		}
	}
}

func TestDiscoverGPUUUIDsReturnsDiscoveryError(t *testing.T) {
	previousSocketPath := podResourcesSocketPath
	podResourcesSocketPath = filepath.Join(t.TempDir(), "missing-kubelet.sock")
	t.Cleanup(func() {
		podResourcesSocketPath = previousSocketPath
	})

	_, err := DiscoverGPUUUIDs(
		context.Background(), nil, "test-pod", "default", "main", "/host/proc", 42, logr.Discard(),
	)
	if err == nil {
		t.Fatal("DiscoverGPUUUIDs succeeded after PodResources lookup failed")
	}
}

func TestDiscoverGPUUUIDsFallsBackToPodResourcesAfterDRAAPILookupError(t *testing.T) {
	installTestPodResourcesServer(t, &podresourcesv1.ListPodResourcesResponse{
		PodResources: []*podresourcesv1.PodResources{
			{
				Name:      "test-pod",
				Namespace: "default",
				Containers: []*podresourcesv1.ContainerResources{
					{
						Name: "main",
						Devices: []*podresourcesv1.ContainerDevices{
							{
								ResourceName: nvidiaGPUResource,
								DeviceIds:    []string{"GPU-a"},
							},
						},
					},
				},
			},
		},
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	got, err := DiscoverGPUUUIDs(
		ctx,
		fake.NewSimpleClientset(),
		"test-pod",
		"default",
		"main",
		"/proc",
		123,
		logr.Discard(),
	)
	if err != nil {
		t.Fatalf("DiscoverGPUUUIDs: %v", err)
	}
	if len(got) != 1 || got[0] != "GPU-a" {
		t.Fatalf("got %v, want [GPU-a]", got)
	}
}

func TestDiscoverGPUUUIDsOrdersDRAPodByContainerOrdinal(t *testing.T) {
	previousSocketPath := podResourcesSocketPath
	podResourcesSocketPath = filepath.Join(t.TempDir(), "missing-kubelet.sock")
	t.Cleanup(func() {
		podResourcesSocketPath = previousSocketPath
	})

	nodeName := "node-1"
	poolName := "pool-node-1"
	namespace := "default"
	podName := "test-pod"
	claimName := "gpu-claim"
	uuid0 := "GPU-aaaaaaaa-1111-2222-3333-444444444444"
	uuid1 := "GPU-bbbbbbbb-5555-6666-7777-888888888888"

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: podName, Namespace: namespace},
		Spec: corev1.PodSpec{
			NodeName: nodeName,
			Containers: []corev1.Container{
				{
					Name: "main",
					Resources: corev1.ResourceRequirements{
						Claims: []corev1.ResourceClaim{{Name: "gpu"}},
					},
				},
			},
			ResourceClaims: []corev1.PodResourceClaim{
				{
					Name:              "gpu",
					ResourceClaimName: &claimName,
				},
			},
		},
	}
	claim := &resourcev1.ResourceClaim{
		ObjectMeta: metav1.ObjectMeta{Name: claimName, Namespace: namespace},
		Status: resourcev1.ResourceClaimStatus{
			Allocation: &resourcev1.AllocationResult{
				Devices: resourcev1.DeviceAllocationResult{
					Results: []resourcev1.DeviceRequestAllocationResult{
						{Driver: nvidiaGPUDRADriver, Pool: poolName, Device: "gpu-1", Request: "gpu"},
						{Driver: nvidiaGPUDRADriver, Pool: poolName, Device: "gpu-0", Request: "gpu"},
					},
				},
			},
		},
	}
	slice := &resourcev1.ResourceSlice{
		ObjectMeta: metav1.ObjectMeta{Name: poolName + "-gpu.nvidia.com-xxx"},
		Spec: resourcev1.ResourceSliceSpec{
			Driver:   nvidiaGPUDRADriver,
			NodeName: &nodeName,
			Pool:     resourcev1.ResourcePool{Name: poolName},
			Devices: []resourcev1.Device{
				{
					Name: "gpu-0",
					Attributes: map[resourcev1.QualifiedName]resourcev1.DeviceAttribute{
						resourcev1.QualifiedName("uuid"): {StringValue: &uuid0},
					},
				},
				{
					Name: "gpu-1",
					Attributes: map[resourcev1.QualifiedName]resourcev1.DeviceAttribute{
						resourcev1.QualifiedName("uuid"): {StringValue: &uuid1},
					},
				},
			},
		},
	}

	client := fake.NewSimpleClientset(pod, claim, slice)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	got, err := discoverGPUs(
		ctx,
		client,
		podName,
		namespace,
		"main",
		"/proc",
		123,
		nvidiaSMITimeout,
		func(context.Context, string, int, time.Duration) (compat.GPUInfo, error) {
			return compat.GPUInfo{
				DriverVersion: "580.65.06",
				Devices: []compat.GPUDevice{
					{UUID: uuid0, ProductName: "NVIDIA A100-SXM4-40GB"},
					{UUID: uuid1, ProductName: "NVIDIA A100-SXM4-40GB"},
				},
			}, nil
		},
		logr.Discard(),
	)
	if err != nil {
		t.Fatalf("discoverGPUs: %v", err)
	}
	// Ordered by the runtime, and still described: the DRA path used to reduce
	// nvidia-smi's answer to an ordering and throw the rest away.
	want := compat.GPUInfo{
		DriverVersion: "580.65.06",
		Devices: []compat.GPUDevice{
			{UUID: uuid0, ProductName: "NVIDIA A100-SXM4-40GB"},
			{UUID: uuid1, ProductName: "NVIDIA A100-SXM4-40GB"},
		},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("discoverGPUs() = %#v, want %#v", got, want)
	}
}

// The kubelet path has its GPUs without nvidia-smi, so it never used to run it.
// It runs it now for the model and driver version, and a failure there costs
// those two and nothing else.
func TestDiscoverGPUsDescribePodResourcesGPUs(t *testing.T) {
	installTestPodResourcesServer(t, &podresourcesv1.ListPodResourcesResponse{
		PodResources: []*podresourcesv1.PodResources{
			{
				Name:      "test-pod",
				Namespace: "default",
				Containers: []*podresourcesv1.ContainerResources{
					{
						Name: "main",
						Devices: []*podresourcesv1.ContainerDevices{
							{
								ResourceName: nvidiaGPUResource,
								DeviceIds:    []string{"GPU-a", "GPU-b"},
							},
						},
					},
				},
			},
		},
	})

	tests := []struct {
		name    string
		visible func(context.Context, string, int, time.Duration) (compat.GPUInfo, error)
		want    compat.GPUInfo
	}{
		{
			name: "described in the kubelet's order",
			visible: func(context.Context, string, int, time.Duration) (compat.GPUInfo, error) {
				return compat.GPUInfo{
					DriverVersion: "580.65.06",
					Devices: []compat.GPUDevice{
						{UUID: "GPU-b", ProductName: "NVIDIA L4"},
						{UUID: "GPU-a", ProductName: "NVIDIA L4"},
					},
				}, nil
			},
			want: compat.GPUInfo{
				DriverVersion: "580.65.06",
				Devices: []compat.GPUDevice{
					{UUID: "GPU-a", ProductName: "NVIDIA L4"},
					{UUID: "GPU-b", ProductName: "NVIDIA L4"},
				},
			},
		},
		{
			name: "undescribed when nvidia-smi cannot be reached",
			visible: func(context.Context, string, int, time.Duration) (compat.GPUInfo, error) {
				return compat.GPUInfo{}, errors.New("nsenter unavailable")
			},
			want: compat.GPUInfo{
				Devices: []compat.GPUDevice{{UUID: "GPU-a"}, {UUID: "GPU-b"}},
			},
		},
		{
			name: "undescribed when nvidia-smi reports other GPUs",
			visible: func(context.Context, string, int, time.Duration) (compat.GPUInfo, error) {
				return compat.GPUInfo{
					DriverVersion: "580.65.06",
					Devices:       []compat.GPUDevice{{UUID: "GPU-z", ProductName: "NVIDIA L4"}},
				}, nil
			},
			want: compat.GPUInfo{
				DriverVersion: "580.65.06",
				Devices:       []compat.GPUDevice{{UUID: "GPU-a"}, {UUID: "GPU-b"}},
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			got, err := discoverGPUs(
				ctx, nil, "test-pod", "default", "main", "/proc", 123, nvidiaSMITimeout, tc.visible, logr.Discard(),
			)
			if err != nil {
				t.Fatalf("discoverGPUs: %v", err)
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("discoverGPUs() = %#v, want %#v", got, tc.want)
			}
		})
	}
}

func TestDiscoverGPUsUseVisibleGPUDescriptions(t *testing.T) {
	installTestPodResourcesServer(t, &podresourcesv1.ListPodResourcesResponse{
		PodResources: []*podresourcesv1.PodResources{
			{
				Name:      "test-pod",
				Namespace: "default",
				Containers: []*podresourcesv1.ContainerResources{
					{
						Name: "main",
						Devices: []*podresourcesv1.ContainerDevices{
							{
								ResourceName: nvidiaGPUResource,
								DeviceIds:    []string{"GPU-a"},
							},
						},
					},
				},
			},
		},
	})
	procRoot := setupFakeContainerDevAndNvidiaSMI(t, 42, map[uint32]uint32{0: 0}, nil, "printf '%s\\n' 'GPU-a, NVIDIA L4, 580.65.06'\n")

	got, err := DiscoverGPUs(
		context.Background(), nil, "test-pod", "default", "main", procRoot, 42, nil, logr.Discard(),
	)
	if err != nil {
		t.Fatalf("DiscoverGPUs: %v", err)
	}
	want := compat.GPUInfo{
		DriverVersion: "580.65.06",
		Devices:       []compat.GPUDevice{{UUID: "GPU-a", ProductName: "NVIDIA L4"}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("DiscoverGPUs() = %#v, want %#v", got, want)
	}
}

func TestDiscoverGPUsFallBackToVisibleGPUs(t *testing.T) {
	installTestPodResourcesServer(t, &podresourcesv1.ListPodResourcesResponse{})
	want := compat.GPUInfo{
		DriverVersion: "580.65.06",
		Devices:       []compat.GPUDevice{{UUID: "GPU-a", ProductName: "NVIDIA L4"}},
	}

	got, err := discoverGPUs(
		context.Background(),
		nil,
		"test-pod",
		"default",
		"main",
		"/host/proc",
		42,
		nvidiaSMITimeout,
		func(context.Context, string, int, time.Duration) (compat.GPUInfo, error) {
			return want, nil
		},
		logr.Discard(),
	)
	if err != nil {
		t.Fatalf("discoverGPUs: %v", err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("discoverGPUs() = %#v, want %#v", got, want)
	}
}

func TestDescribeGPUs(t *testing.T) {
	visible := compat.GPUInfo{
		DriverVersion: "580.65.06",
		Devices: []compat.GPUDevice{
			{UUID: "GPU-b", ProductName: "NVIDIA H100"},
			{UUID: "GPU-extra", ProductName: "NVIDIA L4"},
			{UUID: "GPU-a", ProductName: "NVIDIA A100"},
		},
	}

	got := describeGPUs([]string{"GPU-a", "GPU-b", "GPU-missing"}, visible)
	want := compat.GPUInfo{
		DriverVersion: "580.65.06",
		Devices: []compat.GPUDevice{
			{UUID: "GPU-a", ProductName: "NVIDIA A100"},
			{UUID: "GPU-b", ProductName: "NVIDIA H100"},
			{UUID: "GPU-missing"},
		},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("describeGPUs() = %#v, want %#v", got, want)
	}
}

func TestGPUUUIDs(t *testing.T) {
	env := compat.GPUInfo{
		Devices: []compat.GPUDevice{
			{UUID: "GPU-a"},
			{ProductName: "NVIDIA L4"},
			{UUID: "GPU-b"},
		},
	}

	got := GPUUUIDs(env)
	want := []string{"GPU-a", "GPU-b"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("GPUUUIDs() = %v, want %v", got, want)
	}
}

func TestOrderDRAUUIDsByRuntimeRejectsMismatches(t *testing.T) {
	uuid0 := "GPU-aaaaaaaa-1111-2222-3333-444444444444"
	uuid1 := "GPU-bbbbbbbb-5555-6666-7777-888888888888"
	uuid2 := "GPU-cccccccc-9999-aaaa-bbbb-cccccccccccc"

	tests := []struct {
		name      string
		allocated []string
		visible   []string
	}{
		{
			name:      "count mismatch",
			allocated: []string{uuid0, uuid1},
			visible:   []string{uuid0},
		},
		{
			name:      "different set",
			allocated: []string{uuid0, uuid1},
			visible:   []string{uuid0, uuid2},
		},
		{
			name:      "duplicate allocation",
			allocated: []string{uuid0, uuid0},
			visible:   []string{uuid0, uuid1},
		},
		{
			name:      "invalid allocation UUID",
			allocated: []string{uuid0, "not-a-gpu-uuid"},
			visible:   []string{uuid0, uuid1},
		},
		{
			name:      "duplicate visible",
			allocated: []string{uuid0, uuid1},
			visible:   []string{uuid0, uuid0},
		},
		{
			name:      "invalid visible UUID",
			allocated: []string{uuid0, uuid1},
			visible:   []string{uuid0, "not-a-gpu-uuid"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got, err := orderDRAUUIDsByRuntime(tc.allocated, tc.visible); err == nil {
				t.Fatalf("expected error, got %v", got)
			}
		})
	}
}

func TestFilterProcessesCheckedSurfacesUnsupportedDriver(t *testing.T) {
	origHelper := cudaCheckpointHelperBinary
	t.Cleanup(func() { cudaCheckpointHelperBinary = origHelper })

	t.Run("R550 missing cuCheckpointProcessUnlock fails fast", func(t *testing.T) {
		script := filepath.Join(t.TempDir(), "fake-helper.sh")
		content := "#!/bin/sh\necho '/usr/local/bin/cuda-checkpoint-helper: symbol lookup error: /usr/local/bin/cuda-checkpoint-helper: undefined symbol: cuCheckpointProcessUnlock' >&2\nexit 127\n"
		if err := os.WriteFile(script, []byte(content), 0o755); err != nil {
			t.Fatal(err)
		}
		cudaCheckpointHelperBinary = script

		pids, err := FilterProcessesChecked(context.Background(), []int{101, 102}, logr.Discard())
		if err == nil || !strings.Contains(err.Error(), "driver >= R580") {
			t.Fatalf("FilterProcessesChecked() = (%v, %v), want R580 driver error", pids, err)
		}
	})

	t.Run("mixed CPU and CUDA processes succeed on R580+", func(t *testing.T) {
		script := filepath.Join(t.TempDir(), "fake-helper-ok.sh")
		content := "#!/bin/sh\nif [ \"$3\" = \"102\" ]; then echo 1020; exit 0; fi\nexit 1\n"
		if err := os.WriteFile(script, []byte(content), 0o755); err != nil {
			t.Fatal(err)
		}
		cudaCheckpointHelperBinary = script

		pids, err := FilterProcessesChecked(context.Background(), []int{101, 102}, logr.Discard())
		if err != nil {
			t.Fatalf("FilterProcessesChecked() unexpected error: %v", err)
		}
		if !reflect.DeepEqual(pids, []int{102}) {
			t.Fatalf("FilterProcessesChecked() = %v, want [102]", pids)
		}
	})

	t.Run("timeout and cancel return parent ctx error instead of partial results", func(t *testing.T) {
		script := filepath.Join(t.TempDir(), "fake-helper-slow.sh")
		content := "#!/bin/sh\nif [ \"$3\" = \"101\" ]; then echo 1010; exit 0; fi\nexec sleep 5\n"
		if err := os.WriteFile(script, []byte(content), 0o755); err != nil {
			t.Fatal(err)
		}
		cudaCheckpointHelperBinary = script

		tCtx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()
		pids, err := FilterProcessesChecked(tCtx, []int{101, 102}, logr.Discard())
		if !errors.Is(err, context.DeadlineExceeded) || pids != nil {
			t.Fatalf("FilterProcessesChecked(timeout) = (%v, %v), want (nil, DeadlineExceeded)", pids, err)
		}

		cCtx, cCancel := context.WithCancel(context.Background())
		cCancel()
		pids, err = FilterProcessesChecked(cCtx, []int{101, 102}, logr.Discard())
		if !errors.Is(err, context.Canceled) || pids != nil {
			t.Fatalf("FilterProcessesChecked(canceled) = (%v, %v), want (nil, Canceled)", pids, err)
		}

		pids, err = FilterProcessesChecked(cCtx, nil, logr.Discard())
		if !errors.Is(err, context.Canceled) || pids != nil {
			t.Fatalf("FilterProcessesChecked(canceled, empty) = (%v, %v), want (nil, Canceled)", pids, err)
		}
		pids, err = FilterProcessesChecked(tCtx, []int{}, logr.Discard())
		if !errors.Is(err, context.DeadlineExceeded) || pids != nil {
			t.Fatalf("FilterProcessesChecked(timeout, empty) = (%v, %v), want (nil, DeadlineExceeded)", pids, err)
		}
	})
}

func TestRollbackCheckpointedProcessTree(t *testing.T) {
	tmp := t.TempDir()
	logFile := filepath.Join(tmp, "actions.log")
	script := filepath.Join(tmp, "fake-rollback-helper.sh")
	content := fmt.Sprintf(`#!/bin/sh
if [ "$1" = "--get-state" ]; then
  echo "checkpointed"
  exit 0
fi
echo "$*" >> %q
exit 0
`, logFile)
	if err := os.WriteFile(script, []byte(content), 0o755); err != nil {
		t.Fatal(err)
	}

	if err := RollbackCheckpointedProcessTree(context.Background(), []int{501, 502}, "", script, logr.Discard()); err != nil {
		t.Fatalf("RollbackCheckpointedProcessTree returned error: %v", err)
	}
	raw, err := os.ReadFile(logFile)
	if err != nil {
		t.Fatalf("read action log: %v", err)
	}
	got := strings.Split(strings.TrimSpace(string(raw)), "\n")
	want := []string{
		"--action restore --pid 501",
		"--action unlock --pid 501",
		"--action restore --pid 502",
		"--action unlock --pid 502",
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("rollback actions = %v, want %v", got, want)
	}
}

func TestNvidiaSMIEnvAppendsSearchPathsWithoutOverridingPrependedShims(t *testing.T) {
	got := nvidiaSMIEnv([]string{"FOO=bar", "PATH=/tmp/test-shim:/usr/bin"})
	want := []string{
		"FOO=bar",
		"PATH=/tmp/test-shim:/usr/bin:" + extraNvidiaSMISearchPath,
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("nvidiaSMIEnv() = %v, want %v", got, want)
	}

	gotNoPath := nvidiaSMIEnv([]string{"FOO=bar"})
	wantNoPath := []string{"FOO=bar", "PATH=" + extraNvidiaSMISearchPath}
	if !reflect.DeepEqual(gotNoPath, wantNoPath) {
		t.Fatalf("nvidiaSMIEnv(no PATH) = %v, want %v", gotNoPath, wantNoPath)
	}
}

func TestSortGPUUUIDsByPCIBusOrderPreservesG4PIXSwitchPairs(t *testing.T) {
	procRoot := t.TempDir()
	type fakeGPU struct {
		bdf   string
		minor int
		uuid  string
	}
	// Simulates a g4-standard-384 node with 4 isolated 2-GPU PCIe switch pairs.
	gpus := []fakeGPU{
		{bdf: "0000:05:00.0", minor: 0, uuid: "GPU-00000000-0000-0000-0000-000000000000"},
		{bdf: "0000:06:00.0", minor: 1, uuid: "GPU-00000000-0000-0000-0000-000000000001"},
		{bdf: "0000:25:00.0", minor: 2, uuid: "GPU-00000000-0000-0000-0000-000000000002"},
		{bdf: "0000:26:00.0", minor: 3, uuid: "GPU-00000000-0000-0000-0000-000000000003"},
		{bdf: "0000:85:00.0", minor: 4, uuid: "GPU-00000000-0000-0000-0000-000000000004"},
		{bdf: "0000:86:00.0", minor: 5, uuid: "GPU-00000000-0000-0000-0000-000000000005"},
		{bdf: "0000:a5:00.0", minor: 6, uuid: "GPU-00000000-0000-0000-0000-000000000006"},
		{bdf: "0000:a6:00.0", minor: 7, uuid: "GPU-00000000-0000-0000-0000-000000000007"},
	}
	for _, g := range gpus {
		dir := filepath.Join(procRoot, "driver/nvidia/gpus", g.bdf)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		info := fmt.Sprintf("Model:           NVIDIA RTX PRO 6000 Blackwell Server Edition\nGPU UUID:        %s\nBus Location:    %s\nDevice Minor:    %d\n",
			g.uuid, g.bdf, g.minor)
		if err := os.WriteFile(filepath.Join(dir, "information"), []byte(info), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	// Scrambled PodResources allocation order that previously broke PIX peer pairs across switches.
	scrambled := []string{
		gpus[5].uuid, gpus[0].uuid, gpus[7].uuid, gpus[2].uuid,
		gpus[1].uuid, gpus[6].uuid, gpus[3].uuid, gpus[4].uuid,
	}
	got := sortGPUUUIDsByPCIBusOrderFromRoots(scrambled, []string{procRoot})
	want := []string{
		gpus[0].uuid, gpus[1].uuid, gpus[2].uuid, gpus[3].uuid,
		gpus[4].uuid, gpus[5].uuid, gpus[6].uuid, gpus[7].uuid,
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("sortGPUUUIDsByPCIBusOrderFromRoots() = %v, want %v", got, want)
	}
}

func TestFilterProcessesCheckedSkipsNonCUDAMapsAndPreservesInputOrder(t *testing.T) {
	origHelper := cudaCheckpointHelperBinary
	origRoots := filterProcessesProcRoots
	t.Cleanup(func() {
		cudaCheckpointHelperBinary = origHelper
		filterProcessesProcRoots = origRoots
	})

	procRoot := t.TempDir()
	filterProcessesProcRoots = []string{procRoot}

	writeMaps := func(pid int, content string) {
		t.Helper()
		dir := filepath.Join(procRoot, strconv.Itoa(pid))
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "maps"), []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	// PIDs 100 and 400 are plain CPU processes (neither nvidia nor libcuda in maps).
	writeMaps(100, "7f0000000000-7f0000028000 r-xp 00000000 08:01 123 /usr/lib/x86_64-linux-gnu/libc.so.6\n")
	writeMaps(400, "55a000000000-55a000010000 r-xp 00000000 08:01 456 /usr/bin/python3\n")
	// PID 300 maps libcuda.so.1; PID 200 maps /dev/nvidiactl.
	writeMaps(300, "7f1000000000-7f1001000000 r-xp 00000000 08:01 789 /usr/lib/x86_64-linux-gnu/libcuda.so.1\n")
	writeMaps(200, "7f2000000000-7f2000100000 rw-s 00000000 00:06 999 /dev/nvidiactl\n")
	// PID 600 has an empty 0-byte maps file (like a kernel thread) -> must fall back to probe.
	writeMaps(600, "")
	// PID 500 has no maps directory at all -> must fall back to probe.

	tmp := t.TempDir()
	probeDir := filepath.Join(tmp, "probed")
	if err := os.MkdirAll(probeDir, 0o755); err != nil {
		t.Fatal(err)
	}
	script := filepath.Join(tmp, "fake-probe-helper.sh")
	// Make PID 300 sleep longer than PID 200 and PID 500 so completion order is reversed
	// relative to input slice order [300, 100, 200, 400, 500, 600].
	content := fmt.Sprintf(`#!/bin/sh
pid="$3"
touch "%s/$pid"
case "$pid" in
  300) sleep 0.08; echo 3000; exit 0 ;;
  200) sleep 0.01; echo 2000; exit 0 ;;
  500) sleep 0.01; echo 5000; exit 0 ;;
  *) exit 1 ;;
esac
`, probeDir)
	if err := os.WriteFile(script, []byte(content), 0o755); err != nil {
		t.Fatal(err)
	}
	cudaCheckpointHelperBinary = script

	got, err := FilterProcessesChecked(context.Background(), []int{300, 100, 200, 400, 500, 600}, logr.Discard())
	if err != nil {
		t.Fatalf("FilterProcessesChecked() unexpected error: %v", err)
	}
	want := []int{300, 200, 500}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("FilterProcessesChecked() = %v, want %v (input order preserved)", got, want)
	}

	for _, skippedPID := range []int{100, 400} {
		if _, err := os.Stat(filepath.Join(probeDir, strconv.Itoa(skippedPID))); !os.IsNotExist(err) {
			t.Fatalf("expected non-CUDA pid %d to skip helper invocation via maps pre-filter", skippedPID)
		}
	}
	for _, probedPID := range []int{300, 200, 500, 600} {
		if _, err := os.Stat(filepath.Join(probeDir, strconv.Itoa(probedPID))); err != nil {
			t.Fatalf("expected pid %d to invoke helper probe, stat err: %v", probedPID, err)
		}
	}
}

func TestContainerGPUDiscoveryCacheLifecycle(t *testing.T) {
	const cid = "containerd://cache-test-container"
	t.Cleanup(func() { InvalidateContainerGPUs(cid) })

	// Empty GPU list is never cached.
	CacheContainerGPUs(cid, 42, nil, compat.GPUInfo{}, true)
	if _, _, ok := LookupCachedContainerGPUs(cid, 42, nil); ok {
		t.Fatal("expected empty GPUInfo not to be cached")
	}

	want := compat.GPUInfo{
		DriverVersion: "580.65.06",
		Devices: []compat.GPUDevice{
			{UUID: "GPU-aaaaaaaa-1111-2222-3333-444444444444", ProductName: "NVIDIA H100 80GB HBM3"},
		},
	}
	envAll := []string{"NVIDIA_VISIBLE_DEVICES=all"}
	CacheContainerGPUs(cid, 42, envAll, want, true)

	got, migChecked, ok := LookupCachedContainerGPUs(cid, 42, envAll)
	if !ok || !migChecked || !reflect.DeepEqual(got, want) {
		t.Fatalf("LookupCachedContainerGPUs() = (%#v, %v, %v), want (%#v, true, true)", got, migChecked, ok, want)
	}

	// Mutating caller slice must not mutate cached entry.
	got.Devices[0].UUID = "GPU-mutated"
	gotAgain, _, ok := LookupCachedContainerGPUs(cid, 0, envAll)
	if !ok || !reflect.DeepEqual(gotAgain, want) {
		t.Fatalf("LookupCachedContainerGPUs(pid=0) after caller mutation = (%#v, %v), want (%#v, true)", gotAgain, ok, want)
	}

	// Changing NVIDIA_VISIBLE_DEVICES misses and invalidates.
	if _, _, ok := LookupCachedContainerGPUs(cid, 42, []string{"NVIDIA_VISIBLE_DEVICES=0"}); ok {
		t.Fatal("expected mismatched NVIDIA_VISIBLE_DEVICES to miss")
	}

	// Re-populate and verify PID mismatch invalidates, as does explicit InvalidateContainerGPUs.
	CacheContainerGPUs(cid, 42, envAll, want, false)
	if _, migChecked, ok := LookupCachedContainerGPUs(cid, 42, envAll); !ok || migChecked {
		t.Fatalf("expected migChecked=false on re-cached entry, got ok=%v migChecked=%v", ok, migChecked)
	}
	if _, _, ok := LookupCachedContainerGPUs(cid, 99, envAll); ok {
		t.Fatal("expected mismatched container init PID to miss")
	}
	CacheContainerGPUs(cid, 42, envAll, want, true)
	InvalidateContainerGPUs(cid)
	if _, _, ok := LookupCachedContainerGPUs(cid, 42, envAll); ok {
		t.Fatal("expected InvalidateContainerGPUs to evict entry")
	}
}

func TestProcessTreeHonorsCUDACheckpointConcurrencyAndPhaseBarriers(t *testing.T) {
	t.Setenv(CUDACheckpointConcurrencyEnvVar, "2")

	tmp := t.TempDir()
	eventLog := filepath.Join(tmp, "events.log")
	activeDir := filepath.Join(tmp, "active")
	maxDir := filepath.Join(tmp, "max")
	for _, d := range []string{
		filepath.Join(activeDir, actionCheckpoint),
		filepath.Join(activeDir, actionRestore),
		maxDir,
	} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}

	script := filepath.Join(tmp, "fake-concurrency-helper.sh")
	content := fmt.Sprintf(`#!/bin/sh
set -eu
action=""
pid=""
while [ $# -gt 0 ]; do
  case "$1" in
    --action) action="$2"; shift 2 ;;
    --pid) pid="$2"; shift 2 ;;
    --get-state) echo "running"; exit 0 ;;
    *) shift ;;
  esac
done

printf 'START:%%s:%%s\n' "$action" "$pid" >> %q
if [ "$action" = "checkpoint" ] || [ "$action" = "restore" ]; then
  touch "%s/$action/$pid"
  cur=$(ls -1 "%s/$action" | wc -l | tr -d ' ')
  touch "%s/${action}_${cur}"
  sleep 0.06
  rm -f "%s/$action/$pid"
else
  sleep 0.01
fi
printf 'END:%%s:%%s\n' "$action" "$pid" >> %q
`, eventLog, activeDir, activeDir, maxDir, activeDir, eventLog)
	if err := os.WriteFile(script, []byte(content), 0o755); err != nil {
		t.Fatal(err)
	}

	origHelper := cudaCheckpointHelperBinary
	cudaCheckpointHelperBinary = script
	t.Cleanup(func() { cudaCheckpointHelperBinary = origHelper })

	pids := []int{201, 202, 203, 204}
	ckptTimings, err := CheckpointProcessTree(context.Background(), pids, "", t.TempDir(), logr.Discard())
	if err != nil {
		t.Fatalf("CheckpointProcessTree() error: %v", err)
	}
	resTimings, err := RestoreAndUnlockProcessTree(context.Background(), pids, "", script, logr.Discard())
	if err != nil {
		t.Fatalf("RestoreAndUnlockProcessTree() error: %v", err)
	}

	for _, pid := range pids {
		if ckptTimings.PerPIDLockDuration[pid] <= 0 || ckptTimings.PerPIDCheckpointDuration[pid] <= 0 {
			t.Fatalf("missing per-PID checkpoint timings for %d: %+v", pid, ckptTimings)
		}
		if resTimings.PerPIDRestoreDuration[pid] <= 0 || resTimings.PerPIDUnlockDuration[pid] <= 0 {
			t.Fatalf("missing per-PID restore timings for %d: %+v", pid, resTimings)
		}
	}

	maxObserved := func(act string) int {
		entries, err := os.ReadDir(maxDir)
		if err != nil {
			t.Fatal(err)
		}
		best := 0
		prefix := act + "_"
		for _, e := range entries {
			if nStr, ok := strings.CutPrefix(e.Name(), prefix); ok {
				if n, err := strconv.Atoi(nStr); err == nil && n > best {
					best = n
				}
			}
		}
		return best
	}
	if got := maxObserved(actionCheckpoint); got < 2 || got > 2 {
		t.Fatalf("max concurrent checkpoint helpers = %d, want 2", got)
	}
	if got := maxObserved(actionRestore); got < 2 || got > 2 {
		t.Fatalf("max concurrent restore helpers = %d, want 2", got)
	}

	rawEvents, err := os.ReadFile(eventLog)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(rawEvents)), "\n")
	lastEnd := map[string]int{}
	firstStart := map[string]int{}
	for idx, line := range lines {
		parts := strings.Split(line, ":")
		if len(parts) != 3 {
			t.Fatalf("unexpected event line %q", line)
		}
		kind, act := parts[0], parts[1]
		if kind == "START" {
			if _, seen := firstStart[act]; !seen {
				firstStart[act] = idx
			}
		} else if kind == "END" {
			lastEnd[act] = idx
		}
	}
	if lastEnd[actionLock] >= firstStart[actionCheckpoint] {
		t.Fatalf("lock -> checkpoint barrier violated: last lock end at %d, first checkpoint start at %d; events=%v",
			lastEnd[actionLock], firstStart[actionCheckpoint], lines)
	}
	if lastEnd[actionRestore] >= firstStart[actionUnlock] {
		t.Fatalf("restore -> unlock barrier violated: last restore end at %d, first unlock start at %d; events=%v",
			lastEnd[actionRestore], firstStart[actionUnlock], lines)
	}
}

func TestBuildDeviceMapWithTopology(t *testing.T) {
	numaPtr := func(n int) *int { return &n }
	dev := func(uuid string, numa *int) compat.GPUDevice {
		return compat.GPUDevice{UUID: uuid, ProductName: "NVIDIA L4", NUMANode: numa}
	}

	tests := []struct {
		name    string
		src     []compat.GPUDevice
		dst     []compat.GPUDevice
		want    string
		wantErr bool
	}{
		{
			name: "preserves first-ordinal NUMA pairing when target order is inverted",
			src: []compat.GPUDevice{
				dev("GPU-s0", numaPtr(0)),
				dev("GPU-s4", numaPtr(1)),
				dev("GPU-s5", numaPtr(1)),
				dev("GPU-s6", numaPtr(1)),
			},
			dst: []compat.GPUDevice{
				dev("GPU-d4", numaPtr(1)),
				dev("GPU-d0", numaPtr(0)),
				dev("GPU-d1", numaPtr(0)),
				dev("GPU-d2", numaPtr(0)),
			},
			want: "GPU-s0=GPU-d0,GPU-s4=GPU-d4,GPU-s5=GPU-d1,GPU-s6=GPU-d2",
		},
		{
			name: "pairs mixed multi-socket co-packed slices [3,4,5,6] -> [0,1,2,7]",
			src: []compat.GPUDevice{
				dev("GPU-s3", numaPtr(0)),
				dev("GPU-s4", numaPtr(1)),
				dev("GPU-s5", numaPtr(1)),
				dev("GPU-s6", numaPtr(1)),
			},
			dst: []compat.GPUDevice{
				dev("GPU-d0", numaPtr(0)),
				dev("GPU-d1", numaPtr(0)),
				dev("GPU-d2", numaPtr(0)),
				dev("GPU-d7", numaPtr(1)),
			},
			want: "GPU-s3=GPU-d0,GPU-s4=GPU-d7,GPU-s5=GPU-d1,GPU-s6=GPU-d2",
		},
		{
			name: "handles single-socket NUMA 0 destination [3,4,5,6] -> [0,1,2,3]",
			src: []compat.GPUDevice{
				dev("GPU-s3", numaPtr(0)),
				dev("GPU-s4", numaPtr(1)),
				dev("GPU-s5", numaPtr(1)),
				dev("GPU-s6", numaPtr(1)),
			},
			dst: []compat.GPUDevice{
				dev("GPU-d0", numaPtr(0)),
				dev("GPU-d1", numaPtr(0)),
				dev("GPU-d2", numaPtr(0)),
				dev("GPU-d3", numaPtr(0)),
			},
			want: "GPU-s3=GPU-d0,GPU-s4=GPU-d1,GPU-s5=GPU-d2,GPU-s6=GPU-d3",
		},
		{
			name: "handles single-socket NUMA 1 destination [3,4,5,6] -> [4,5,6,7]",
			src: []compat.GPUDevice{
				dev("GPU-s3", numaPtr(0)),
				dev("GPU-s4", numaPtr(1)),
				dev("GPU-s5", numaPtr(1)),
				dev("GPU-s6", numaPtr(1)),
			},
			dst: []compat.GPUDevice{
				dev("GPU-d4", numaPtr(1)),
				dev("GPU-d5", numaPtr(1)),
				dev("GPU-d6", numaPtr(1)),
				dev("GPU-d7", numaPtr(1)),
			},
			want: "GPU-s3=GPU-d7,GPU-s4=GPU-d4,GPU-s5=GPU-d5,GPU-s6=GPU-d6",
		},
		{
			name: "identity UUIDs return empty device map even when target order differs",
			src: []compat.GPUDevice{
				dev("GPU-same0", numaPtr(0)),
				dev("GPU-same4", numaPtr(1)),
			},
			dst: []compat.GPUDevice{
				dev("GPU-same4", numaPtr(1)),
				dev("GPU-same0", numaPtr(0)),
			},
			want: "",
		},
		{
			name: "missing NUMA metadata falls back to positional BuildDeviceMap",
			src: []compat.GPUDevice{
				dev("GPU-s0", nil),
				dev("GPU-s1", nil),
			},
			dst: []compat.GPUDevice{
				dev("GPU-d0", numaPtr(1)),
				dev("GPU-d1", numaPtr(0)),
			},
			want: "GPU-s0=GPU-d0,GPU-s1=GPU-d1",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := BuildDeviceMapWithTopology(tc.src, tc.dst, logr.Discard())
			if (err != nil) != tc.wantErr {
				t.Fatalf("BuildDeviceMapWithTopology() error = %v, wantErr %v", err, tc.wantErr)
			}
			if got != tc.want {
				t.Fatalf("BuildDeviceMapWithTopology() = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestEnrichGPUDevicesWithNUMANormalizes8DigitPCIDomain(t *testing.T) {
	procRoot := t.TempDir()
	infoDir := filepath.Join(procRoot, "driver/nvidia/gpus/00000000:85:00.0")
	if err := os.MkdirAll(infoDir, 0o755); err != nil {
		t.Fatal(err)
	}
	infoBody := "Model: \t\t NVIDIA L4\nGPU UUID: \t GPU-11111111-2222-3333-4444-555555555555\nBus Location: \t 00000000:85:00.0\nDevice Minor: \t 4\n"
	if err := os.WriteFile(filepath.Join(infoDir, "information"), []byte(infoBody), 0o644); err != nil {
		t.Fatal(err)
	}
	sysPCIDir := filepath.Join(procRoot, "1/root/sys/bus/pci/devices/0000:85:00.0")
	if err := os.MkdirAll(sysPCIDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(sysPCIDir, "numa_node"), []byte("1\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	in := compat.GPUInfo{
		DriverVersion: "580.126.20",
		Devices: []compat.GPUDevice{
			{UUID: "GPU-11111111-2222-3333-4444-555555555555", ProductName: "NVIDIA L4"},
		},
	}
	got := enrichGPUDevicesWithNUMA(procRoot, in)
	if len(got.Devices) != 1 || got.Devices[0].NUMANode == nil || *got.Devices[0].NUMANode != 1 {
		t.Fatalf("enrichGPUDevicesWithNUMA() = %#v, want NUMANode=1", got)
	}
}

func TestNvidiaSMISuppressionGuardBlocksAllSubprocessPaths(t *testing.T) {
	t.Cleanup(func() {
		SetNvidiaSMISuppressed(false)
		SetNvidiaSMIGuard(nil)
	})

	markerFile := filepath.Join(t.TempDir(), "nvidia-smi-called")
	script := fmt.Sprintf("touch %q\nprintf '%%s\\n' 'GPU-11111111-2222-3333-4444-555555555555, NVIDIA A100-SXM4-80GB, 580.65.06'\n", markerFile)
	procRoot := setupFakeContainerDevAndNvidiaSMI(t, 42, map[uint32]uint32{0: 0}, nil, script)

	SetNvidiaSMISuppressed(true)
	if _, err := DiscoverVisibleGPUs(context.Background(), procRoot, 42, time.Second); !errors.Is(err, ErrNvidiaSMISuppressed) {
		t.Fatalf("DiscoverVisibleGPUs error = %v, want ErrNvidiaSMISuppressed", err)
	}
	if _, err := DiscoverMIGSlices(context.Background(), procRoot, 42); err != nil {
		// No MIG caps exposed -> returns nil before nvidia-smi; test with MIG cap minor too:
		_ = err
	}
	if _, err := DiscoverGPUs(context.Background(), nil, "pod", "ns", "ctr", procRoot, 42, []string{"NVIDIA_VISIBLE_DEVICES=0"}, logr.Discard()); !errors.Is(err, ErrNvidiaSMISuppressed) {
		t.Fatalf("DiscoverGPUs(NVIDIA_VISIBLE_DEVICES=0) error = %v, want ErrNvidiaSMISuppressed", err)
	}
	if _, statErr := os.Stat(markerFile); !os.IsNotExist(statErr) {
		t.Fatalf("expected zero nvidia-smi executions while SetNvidiaSMISuppressed(true), statErr=%v", statErr)
	}

	SetNvidiaSMISuppressed(false)
	guardActive := true
	SetNvidiaSMIGuard(func() bool { return guardActive })
	if _, err := DiscoverVisibleGPUs(context.Background(), procRoot, 42, time.Second); !errors.Is(err, ErrNvidiaSMISuppressed) {
		t.Fatalf("DiscoverVisibleGPUs with callback guard error = %v, want ErrNvidiaSMISuppressed", err)
	}
	if _, statErr := os.Stat(markerFile); !os.IsNotExist(statErr) {
		t.Fatalf("expected zero nvidia-smi executions while callback guard active, statErr=%v", statErr)
	}

	guardActive = false
	got, err := DiscoverVisibleGPUs(context.Background(), procRoot, 42, time.Second)
	if err != nil || len(got.Devices) != 1 {
		t.Fatalf("expected DiscoverVisibleGPUs to succeed once guard cleared, got=%#v err=%v", got, err)
	}
	if _, statErr := os.Stat(markerFile); statErr != nil {
		t.Fatalf("expected nvidia-smi marker after guard cleared: %v", statErr)
	}
}
