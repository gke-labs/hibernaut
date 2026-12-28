// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package types

// GangManifest binds a multi-node member snapshot to its coordinated gang generation
// and exact virtual IP endpoints preserved across CRIU restore. It is omitted for
// single-node snapshots so restore behavior stays unchanged.
type GangManifest struct {
	ID                    string           `yaml:"id" json:"id"`
	WKey                  string           `yaml:"wkey,omitempty" json:"wkey,omitempty"`
	Gen                   uint64           `yaml:"gen" json:"gen"`
	VIPCIDR               string           `yaml:"vipCIDR" json:"vipCIDR"`
	OwnVIP                string           `yaml:"ownVIP" json:"ownVIP"`
	PeerVIPs              []string         `yaml:"peerVIPs,omitempty" json:"peerVIPs,omitempty"`
	SocketCount           int              `yaml:"socketCount" json:"socketCount"`
	SocketTuples          []string         `yaml:"socketTuples,omitempty" json:"socketTuples,omitempty"`
	SocketTuplesTruncated bool             `yaml:"socketTuplesTruncated,omitempty" json:"socketTuplesTruncated,omitempty"`
	GateSHA256            string           `yaml:"gateSHA256,omitempty" json:"gateSHA256,omitempty"`
	CPUCount              int              `yaml:"cpuCount,omitempty" json:"cpuCount,omitempty"`
	NUMALayout            string           `yaml:"numaLayout,omitempty" json:"numaLayout,omitempty"`
	ThreadAffinities      map[string][]int `yaml:"threadAffinities,omitempty" json:"threadAffinities,omitempty"`
	DeferredResume        bool             `yaml:"deferredResume,omitempty" json:"deferredResume,omitempty"`
	SilentGPU             bool             `yaml:"silentGPU,omitempty" json:"silentGPU,omitempty"`
}
