// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// Modifications Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

package executor

import (
	"bufio"
	"bytes"
	"context"
	"os"
	"sort"
	"strings"

	"github.com/ai-dynamo/snapshot/agent/internal/pagebroker"
	"github.com/ai-dynamo/snapshot/agent/pkg/types"
)

// hostCPUInfoPath is the procfs CPU feature source read on capture and restore.
// Variable so unit tests can point at deterministic fixtures.
var hostCPUInfoPath = "/proc/cpuinfo"

// ParseCPUInfoFeatures extracts deduplicated, sorted, lowercase CPU feature
// tokens from Linux /proc/cpuinfo content ("flags" on x86_64 and "Features" on
// arm64).
func ParseCPUInfoFeatures(data []byte) []string {
	seen := make(map[string]struct{})
	scanner := bufio.NewScanner(bytes.NewReader(data))
	// Allow long /proc/cpuinfo flag lines on modern multi-extension CPUs.
	scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	for scanner.Scan() {
		line := scanner.Text()
		key, val, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		switch strings.TrimSpace(key) {
		case "flags", "Features":
			for _, token := range strings.Fields(val) {
				if normalized := strings.ToLower(strings.TrimSpace(token)); normalized != "" {
					seen[normalized] = struct{}{}
				}
			}
		}
	}
	if len(seen) == 0 {
		return nil
	}
	features := make([]string, 0, len(seen))
	for f := range seen {
		features = append(features, f)
	}
	sort.Strings(features)
	return features
}

// ReadHostCPUFeatures reads and parses the current host's /proc/cpuinfo flags.
// Returns nil when /proc/cpuinfo is unreadable or carries no feature lines.
func ReadHostCPUFeatures() []string {
	data, err := os.ReadFile(hostCPUInfoPath)
	if err != nil {
		return nil
	}
	return ParseCPUInfoFeatures(data)
}

// FetchArtifactManifest reads a publication's manifest through PageBroker's
// metadata transaction, releasing it on every exit.
func FetchArtifactManifest(ctx context.Context, controlSocketPath string, artifact *pagebroker.PublishedArtifact) (*types.CheckpointManifest, error) {
	return fetchArtifactMetadata(ctx, pagebroker.Client{ControlSocketPath: controlSocketPath}, artifact)
}
