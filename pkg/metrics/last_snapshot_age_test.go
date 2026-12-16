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

package metrics

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestLastSnapshotAgeSecondsGauge(t *testing.T) {
	agentReg := NewRegistry(false)
	require.NotContains(t, agentReg.RenderText(), "hibernaut_last_snapshot_age_seconds")

	reg := NewRegistry(true)
	reg.ReplaceLastSnapshotAges(map[HibernautKey]float64{
		{Namespace: "team-b", Name: "job-2"}: 12.5,
		{Namespace: "team-a", Name: "job-1"}: 45.25,
		{Namespace: "team-a", Name: "neg"}:   -3,
		{Namespace: "team-a", Name: "nan"}:   math.NaN(),
		{Namespace: "team-a", Name: "inf"}:   math.Inf(1),
		{Namespace: "", Name: "ignored"}:     10,
		{Namespace: "team-a", Name: ""}:      10,
	})
	body := reg.RenderText()
	require.Contains(t, body, "# TYPE hibernaut_last_snapshot_age_seconds gauge")
	require.Contains(t, body, `hibernaut_last_snapshot_age_seconds{namespace="team-a",name="job-1"} 45.25`)
	require.Contains(t, body, `hibernaut_last_snapshot_age_seconds{namespace="team-b",name="job-2"} 12.50`)
	require.Contains(t, body, `hibernaut_last_snapshot_age_seconds{namespace="team-a",name="neg"} 0.00`)
	require.Contains(t, body, `hibernaut_last_snapshot_age_seconds{namespace="team-a",name="nan"} 0.00`)
	require.Contains(t, body, `hibernaut_last_snapshot_age_seconds{namespace="team-a",name="inf"} 0.00`)
	require.NotContains(t, body, `name="ignored"`)

	// Updating and dropping removed CRs leaves only currently active entries.
	reg.ReplaceLastSnapshotAges(map[HibernautKey]float64{
		{Namespace: "team-a", Name: "job-1"}: 90,
	})
	updated := reg.RenderText()
	require.Contains(t, updated, `hibernaut_last_snapshot_age_seconds{namespace="team-a",name="job-1"} 90.00`)
	require.NotContains(t, updated, `name="job-2"`)

	// ClearLastSnapshotAges drops every series on leader step-down.
	reg.ClearLastSnapshotAges()
	cleared := reg.RenderText()
	require.Contains(t, cleared, "# TYPE hibernaut_last_snapshot_age_seconds gauge")
	require.NotContains(t, cleared, `hibernaut_last_snapshot_age_seconds{`)
}
