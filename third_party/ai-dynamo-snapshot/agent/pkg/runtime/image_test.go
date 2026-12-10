// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// Modifications Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"context"
	"errors"
	"strings"
	"testing"

	runtimeapi "k8s.io/cri-api/pkg/apis/runtime/v1"
)

type fakeContainerStatusService struct {
	response *runtimeapi.ContainerStatusResponse
	err      error
	verbose  bool
}

func (f *fakeContainerStatusService) ContainerStatus(_ context.Context, _ string, verbose bool) (*runtimeapi.ContainerStatusResponse, error) {
	f.verbose = verbose
	return f.response, f.err
}

func TestResolveContainerImageID(t *testing.T) {
	tests := []struct {
		name      string
		service   *fakeContainerStatusService
		want      string
		wantError string
	}{
		{
			name: "returns the runtime image ID",
			service: &fakeContainerStatusService{response: &runtimeapi.ContainerStatusResponse{
				Status: &runtimeapi.ContainerStatus{ImageId: " sha256:config "},
			}},
			want: "sha256:config",
		},
		{
			name:      "rejects a missing status",
			service:   &fakeContainerStatusService{response: &runtimeapi.ContainerStatusResponse{}},
			wantError: "is missing",
		},
		{
			name: "accepts an unavailable runtime image ID",
			service: &fakeContainerStatusService{response: &runtimeapi.ContainerStatusResponse{
				Status: &runtimeapi.ContainerStatus{},
			}},
		},
		{
			name:      "reports the runtime error",
			service:   &fakeContainerStatusService{err: errors.New("unavailable")},
			wantError: "unavailable",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := resolveContainerImageID(context.Background(), tc.service, "container-id")
			if tc.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantError) {
					t.Fatalf("error = %v, want containing %q", err, tc.wantError)
				}
				return
			}
			if err != nil {
				t.Fatalf("resolveContainerImageID: %v", err)
			}
			if got != tc.want {
				t.Fatalf("image ID = %q, want %q", got, tc.want)
			}
			if tc.service.verbose {
				t.Fatal("ContainerStatus requested verbose output")
			}
		})
	}
}

func TestResolveContainerExitStatus(t *testing.T) {
	tests := []struct {
		name         string
		id           string
		service      *fakeContainerStatusService
		wantExited   bool
		wantExitCode int32
		wantError    string
	}{
		{
			name: "exited cleanly with code 0 strips runtime prefix",
			id:   "containerd://abc123",
			service: &fakeContainerStatusService{response: &runtimeapi.ContainerStatusResponse{
				Status: &runtimeapi.ContainerStatus{
					State:    runtimeapi.ContainerState_CONTAINER_EXITED,
					ExitCode: 0,
				},
			}},
			wantExited:   true,
			wantExitCode: 0,
		},
		{
			name: "exited with non-zero exit code",
			id:   "abc123",
			service: &fakeContainerStatusService{response: &runtimeapi.ContainerStatusResponse{
				Status: &runtimeapi.ContainerStatus{
					State:    runtimeapi.ContainerState_CONTAINER_EXITED,
					ExitCode: 137,
				},
			}},
			wantExited:   true,
			wantExitCode: 137,
		},
		{
			name: "still running container reports not exited",
			id:   "abc123",
			service: &fakeContainerStatusService{response: &runtimeapi.ContainerStatusResponse{
				Status: &runtimeapi.ContainerStatus{
					State:    runtimeapi.ContainerState_CONTAINER_RUNNING,
					ExitCode: 0,
				},
			}},
			wantExited:   false,
			wantExitCode: 0,
		},
		{
			name:      "missing status fails closed",
			id:        "abc123",
			service:   &fakeContainerStatusService{response: &runtimeapi.ContainerStatusResponse{}},
			wantError: "is missing",
		},
		{
			name:      "CRI RPC error propagates",
			id:        "abc123",
			service:   &fakeContainerStatusService{err: errors.New("rpc unavailable")},
			wantError: "rpc unavailable",
		},
		{
			name:      "empty container ID rejected",
			id:        "   ",
			service:   &fakeContainerStatusService{},
			wantError: "container ID is empty",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			exited, code, err := resolveContainerExitStatus(context.Background(), tc.service, tc.id)
			if tc.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantError) {
					t.Fatalf("error = %v, want containing %q", err, tc.wantError)
				}
				return
			}
			if err != nil {
				t.Fatalf("resolveContainerExitStatus: %v", err)
			}
			if exited != tc.wantExited || code != tc.wantExitCode {
				t.Fatalf("got (exited=%t, code=%d), want (exited=%t, code=%d)", exited, code, tc.wantExited, tc.wantExitCode)
			}
			if tc.service.verbose {
				t.Fatal("ContainerStatus requested verbose output")
			}
		})
	}
}
