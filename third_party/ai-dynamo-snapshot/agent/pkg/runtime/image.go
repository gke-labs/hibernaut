// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// Modifications Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"context"
	"fmt"
	"strings"
	"time"

	runtimeapi "k8s.io/cri-api/pkg/apis/runtime/v1"
)

const containerImageIDTimeout = 10 * time.Second

type containerStatusService interface {
	ContainerStatus(context.Context, string, bool) (*runtimeapi.ContainerStatusResponse, error)
}

func resolveContainerImageID(ctx context.Context, svc containerStatusService, containerID string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, containerImageIDTimeout)
	defer cancel()

	response, err := svc.ContainerStatus(ctx, containerID, false)
	if err != nil {
		return "", fmt.Errorf("failed to get container status for %s: %w", containerID, err)
	}
	status := response.GetStatus()
	if status == nil {
		return "", fmt.Errorf("container status for %s is missing", containerID)
	}
	return strings.TrimSpace(status.GetImageId()), nil
}

func resolveContainerExitStatus(ctx context.Context, svc containerStatusService, containerID string) (exited bool, exitCode int32, err error) {
	id := StripCRIScheme(strings.TrimSpace(containerID))
	if id == "" {
		return false, 0, fmt.Errorf("container ID is empty")
	}
	ctx, cancel := context.WithTimeout(ctx, containerImageIDTimeout)
	defer cancel()

	response, err := svc.ContainerStatus(ctx, id, false)
	if err != nil {
		return false, 0, fmt.Errorf("failed to get container status for %s: %w", containerID, err)
	}
	status := response.GetStatus()
	if status == nil {
		return false, 0, fmt.Errorf("container status for %s is missing", containerID)
	}
	if status.GetState() != runtimeapi.ContainerState_CONTAINER_EXITED {
		return false, 0, nil
	}
	return true, status.GetExitCode(), nil
}
