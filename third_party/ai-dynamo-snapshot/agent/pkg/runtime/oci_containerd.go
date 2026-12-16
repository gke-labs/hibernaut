// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// Modifications Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"context"
	"errors"
	"fmt"
	"strings"

	containerd "github.com/containerd/containerd/v2/client"
	"github.com/containerd/containerd/v2/pkg/namespaces"
	specs "github.com/opencontainers/runtime-spec/specs-go"
	internalapi "k8s.io/cri-api/pkg/apis"
)

// k8sNamespace is containerd's conventional namespace for kubelet-managed
// containers.
const k8sNamespace = "k8s.io"

type ContainerdRuntime struct {
	client *containerd.Client
	cri    internalapi.RuntimeService
}

func NewContainerdRuntime(socket string) (*ContainerdRuntime, error) {
	client, err := containerd.New(socket)
	if err != nil {
		return nil, fmt.Errorf("failed to dial containerd at %s: %w", socket, err)
	}
	cri, err := newRemoteRuntimeService(socket)
	if err != nil {
		_ = client.Close()
		return nil, fmt.Errorf("failed to dial containerd CRI at %s: %w", socket, err)
	}
	return &ContainerdRuntime{client: client, cri: cri}, nil
}

func (r *ContainerdRuntime) Close() error {
	return errors.Join(r.cri.Close(context.Background()), r.client.Close())
}

func (r *ContainerdRuntime) ResolveContainerImageID(ctx context.Context, containerID string) (string, error) {
	return resolveContainerImageID(ctx, r.cri, containerID)
}

func (r *ContainerdRuntime) ResolveContainerPodUID(ctx context.Context, containerID string) (string, error) {
	return resolveContainerPodUID(ctx, r.cri, containerID)
}

func (r *ContainerdRuntime) ResolveContainerExitStatus(ctx context.Context, containerID string) (bool, int32, error) {
	return resolveContainerExitStatus(ctx, r.cri, containerID)
}

func (r *ContainerdRuntime) ResolveContainerRuntimeName(ctx context.Context, containerID string) (string, error) {
	if r == nil || r.client == nil {
		return "", errors.New("containerd client is not initialized")
	}
	id := StripCRIScheme(strings.TrimSpace(containerID))
	if id == "" {
		return "", errors.New("container ID is empty")
	}
	infoCtx, cancel := context.WithTimeout(namespaces.WithNamespace(ctx, k8sNamespace), criCallTimeout)
	defer cancel()
	container, err := r.client.LoadContainer(infoCtx, id)
	if err != nil {
		return "", fmt.Errorf("failed to load container %s: %w", id, err)
	}
	info, err := container.Info(infoCtx, containerd.WithoutRefreshedMetadata)
	if err != nil {
		return "", fmt.Errorf("failed to inspect container %s info: %w", id, err)
	}
	return strings.TrimSpace(info.Runtime.Name), nil
}

func (r *ContainerdRuntime) TerminateContainer(ctx context.Context, containerID string) error {
	id, err := containerIDForRuntime(containerID, "containerd://")
	if err != nil {
		return fmt.Errorf("invalid containerd container ID %q: %w", containerID, err)
	}
	if err := stopContainerIfPresent(ctx, r.cri, id); err != nil {
		return fmt.Errorf("failed to terminate container %s: %w", containerID, err)
	}
	return nil
}

func (r *ContainerdRuntime) ResolveContainer(ctx context.Context, containerID string) (int, *specs.Spec, error) {
	ctx = namespaces.WithNamespace(ctx, k8sNamespace)

	container, err := r.client.LoadContainer(ctx, containerID)
	if err != nil {
		return 0, nil, fmt.Errorf("failed to load container %s: %w", containerID, err)
	}

	task, err := container.Task(ctx, nil)
	if err != nil {
		return 0, nil, fmt.Errorf("failed to get task for container %s: %w", containerID, err)
	}

	spec, err := container.Spec(ctx)
	if err != nil {
		return 0, nil, fmt.Errorf("failed to get spec for container %s: %w", containerID, err)
	}

	return int(task.Pid()), spec, nil
}

func (r *ContainerdRuntime) ResolveContainerByPod(ctx context.Context, podName, podNamespace, containerName string) (int, *specs.Spec, error) {
	return r.ResolveContainerByPodUID(ctx, podName, podNamespace, "", containerName)
}

func (r *ContainerdRuntime) ResolveContainerByPodUID(ctx context.Context, podName, podNamespace, podUID, containerName string) (int, *specs.Spec, error) {
	container, err := r.findRunningContainerByPodUID(ctx, podName, podNamespace, podUID, containerName)
	if err != nil {
		return 0, nil, err
	}
	ctx = namespaces.WithNamespace(ctx, k8sNamespace)

	task, err := container.Task(ctx, nil)
	if err != nil {
		return 0, nil, fmt.Errorf("failed to get task for container %s (pod %s/%s): %w", container.ID(), podNamespace, podName, err)
	}
	spec, err := container.Spec(ctx)
	if err != nil {
		return 0, nil, fmt.Errorf("failed to get spec for container %s (pod %s/%s): %w", container.ID(), podNamespace, podName, err)
	}
	return int(task.Pid()), spec, nil
}

func (r *ContainerdRuntime) ResolveContainerIDByPod(ctx context.Context, podName, podNamespace, containerName string) (string, error) {
	return r.ResolveContainerIDByPodUID(ctx, podName, podNamespace, "", containerName)
}

func (r *ContainerdRuntime) ResolveContainerIDByPodUID(ctx context.Context, podName, podNamespace, podUID, containerName string) (string, error) {
	container, err := r.findRunningContainerByPodUID(ctx, podName, podNamespace, podUID, containerName)
	if err != nil {
		return "", err
	}
	return container.ID(), nil
}

func buildContainerdPodFilter(podName, podNamespace, podUID, containerName string) string {
	filter := fmt.Sprintf("labels.\"io.kubernetes.pod.name\"==%s,labels.\"io.kubernetes.pod.namespace\"==%s,labels.\"io.kubernetes.container.name\"==%s",
		podName, podNamespace, containerName)
	if uid := strings.TrimSpace(podUID); uid != "" {
		filter += fmt.Sprintf(",labels.%q==%s", kubeletPodUIDLabel, uid)
	}
	return filter
}

func (r *ContainerdRuntime) findRunningContainerByPodUID(ctx context.Context, podName, podNamespace, podUID, containerName string) (containerd.Container, error) {
	ctx = namespaces.WithNamespace(ctx, k8sNamespace)

	filter := buildContainerdPodFilter(podName, podNamespace, podUID, containerName)

	containers, err := r.client.Containers(ctx, filter)
	if err != nil {
		return nil, fmt.Errorf("failed to list containers for pod %s/%s: %w", podNamespace, podName, err)
	}
	if len(containers) == 0 {
		return nil, fmt.Errorf("no container found for pod %s/%s container %s", podNamespace, podName, containerName)
	}

	// During container restarts, both the old and new container may be listed;
	// pick the first with a live task.
	for _, c := range containers {
		if _, err := c.Task(ctx, nil); err == nil {
			return c, nil
		}
	}
	return nil, fmt.Errorf("no running container found for pod %s/%s container %s (%d candidates)", podNamespace, podName, containerName, len(containers))
}
