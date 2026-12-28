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

package main

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"
)

const (
	maxCapturedThreadAffinities = 4096
	maxAffinityRestoreWarnings  = 10
	cpuSetMaxCPUs               = len(unix.CPUSet{}) * 64
)

func gangProcRoot() string {
	if info, err := os.Stat("/host/proc"); err == nil && info.IsDir() {
		return "/host/proc"
	}
	return "/proc"
}

func gangSysRoot() string {
	if _, err := os.Stat("/host/sys/devices/system/cpu/online"); err == nil {
		return "/host/sys"
	}
	return "/sys"
}

func countCPUList(spec string) int {
	trimmed := strings.TrimSpace(spec)
	if trimmed == "" {
		return 0
	}
	total := 0
	for _, token := range strings.Split(trimmed, ",") {
		token = strings.TrimSpace(token)
		if token == "" {
			return 0
		}
		loStr, hiStr, hasDash := strings.Cut(token, "-")
		lo, err := strconv.Atoi(strings.TrimSpace(loStr))
		if err != nil || lo < 0 {
			return 0
		}
		hi := lo
		if hasDash {
			hi, err = strconv.Atoi(strings.TrimSpace(hiStr))
			if err != nil || hi < lo {
				return 0
			}
		}
		total += hi - lo + 1
	}
	return total
}

func readHostCPUTopology(sysRoot string) (int, string) {
	rawOnline, err := os.ReadFile(filepath.Join(sysRoot, "devices", "system", "cpu", "online"))
	if err != nil {
		return 0, ""
	}
	online := strings.TrimSpace(string(rawOnline))
	cpuCount := countCPUList(online)
	if online == "" || cpuCount <= 0 {
		return 0, ""
	}
	type numaNode struct {
		id      int
		cpulist string
	}
	var nodes []numaNode
	entries, err := os.ReadDir(filepath.Join(sysRoot, "devices", "system", "node"))
	if err == nil {
		for _, ent := range entries {
			suffix, ok := strings.CutPrefix(ent.Name(), "node")
			if !ok {
				continue
			}
			id, nErr := strconv.Atoi(suffix)
			if nErr != nil || id < 0 {
				continue
			}
			rawList, rErr := os.ReadFile(filepath.Join(sysRoot, "devices", "system", "node", ent.Name(), "cpulist"))
			if rErr != nil {
				continue
			}
			if list := strings.TrimSpace(string(rawList)); list != "" {
				nodes = append(nodes, numaNode{id: id, cpulist: list})
			}
		}
	}
	sort.Slice(nodes, func(i, j int) bool { return nodes[i].id < nodes[j].id })
	parts := make([]string, 0, 1+len(nodes))
	parts = append(parts, "online="+online)
	for _, n := range nodes {
		parts = append(parts, fmt.Sprintf("n%d:%s", n.id, n.cpulist))
	}
	return cpuCount, strings.Join(parts, ";")
}

func shouldSkipAffinityRestoreForTopology(srcCPUs int, srcLayout, sysRoot string) (bool, int, string) {
	if srcCPUs <= 0 && srcLayout == "" {
		return false, 0, ""
	}
	dstCPUs, dstLayout := readHostCPUTopology(sysRoot)
	return dstCPUs != srcCPUs || dstLayout != srcLayout, dstCPUs, dstLayout
}

func countSavedAffinityTIDs(saved map[string][]int) int {
	total := 0
	for _, tids := range saved {
		total += len(tids)
	}
	return total
}

func isStrictSubsetCPUSet(sub, sup unix.CPUSet) bool {
	if sub.Count() == 0 || sub == sup {
		return false
	}
	for i := range sub {
		if sub[i]&^sup[i] != 0 {
			return false
		}
	}
	return true
}

func sysGetAffinity(tid int) (unix.CPUSet, error) {
	var set unix.CPUSet
	if err := unix.SchedGetaffinity(tid, &set); err != nil {
		return set, err
	}
	return set, nil
}

func sysSetAffinity(tid int, set *unix.CPUSet) error {
	return unix.SchedSetaffinity(tid, set)
}

func formatCPUList(set *unix.CPUSet) string {
	if set == nil {
		return ""
	}
	var parts []string
	start := -1
	for cpu := 0; cpu < cpuSetMaxCPUs; cpu++ {
		if set.IsSet(cpu) {
			if start < 0 {
				start = cpu
			}
			continue
		}
		if start >= 0 {
			parts = appendCPURange(parts, start, cpu-1)
			start = -1
		}
	}
	if start >= 0 {
		parts = appendCPURange(parts, start, cpuSetMaxCPUs-1)
	}
	return strings.Join(parts, ",")
}

func appendCPURange(parts []string, start, end int) []string {
	if start == end {
		return append(parts, strconv.Itoa(start))
	}
	return append(parts, fmt.Sprintf("%d-%d", start, end))
}

func parseCPUList(spec string) (unix.CPUSet, error) {
	var set unix.CPUSet
	trimmed := strings.TrimSpace(spec)
	if trimmed == "" {
		return set, fmt.Errorf("empty cpu list")
	}
	for _, token := range strings.Split(trimmed, ",") {
		token = strings.TrimSpace(token)
		if token == "" {
			return unix.CPUSet{}, fmt.Errorf("empty token in cpu list %q", spec)
		}
		loStr, hiStr, hasDash := strings.Cut(token, "-")
		lo, err := strconv.Atoi(strings.TrimSpace(loStr))
		if err != nil || lo < 0 || lo >= cpuSetMaxCPUs {
			return unix.CPUSet{}, fmt.Errorf("invalid cpu index %q in %q", loStr, spec)
		}
		hi := lo
		if hasDash {
			hi, err = strconv.Atoi(strings.TrimSpace(hiStr))
			if err != nil || hi < lo || hi >= cpuSetMaxCPUs {
				return unix.CPUSet{}, fmt.Errorf("invalid cpu range %q in %q", token, spec)
			}
		}
		for cpu := lo; cpu <= hi; cpu++ {
			set.Set(cpu)
		}
	}
	return set, nil
}

func intersectCPUSets(a, b unix.CPUSet) (unix.CPUSet, bool) {
	var out unix.CPUSet
	for i := range out {
		out[i] = a[i] & b[i]
	}
	return out, out.Count() > 0
}

func readTaskNSpid(statusPath string) (int, int, error) {
	raw, err := os.ReadFile(statusPath)
	if err != nil {
		return 0, 0, err
	}
	for _, line := range strings.Split(string(raw), "\n") {
		if !strings.HasPrefix(line, "NSpid:") {
			continue
		}
		fields := strings.Fields(strings.TrimPrefix(line, "NSpid:"))
		if len(fields) == 0 {
			return 0, 0, fmt.Errorf("empty NSpid line in %s", statusPath)
		}
		tid, err := strconv.Atoi(fields[len(fields)-1])
		if err != nil || tid <= 0 {
			return 0, 0, fmt.Errorf("invalid inner TID %q in %s", fields[len(fields)-1], statusPath)
		}
		return len(fields), tid, nil
	}
	return 0, 0, fmt.Errorf("missing NSpid line in %s", statusPath)
}

func readInnerTIDFromStatus(statusPath string) (int, error) {
	_, tid, err := readTaskNSpid(statusPath)
	return tid, err
}

func readPIDNamespace(path string) (string, error) {
	ns, err := os.Readlink(path)
	if err != nil {
		return "", err
	}
	if strings.TrimSpace(ns) == "" {
		return "", fmt.Errorf("empty pid namespace symlink %s", path)
	}
	return ns, nil
}

// selectWorkloadRootPID picks the workload entrypoint from container cgroup host PIDs,
// preferring the deepest PID namespace (skipping outer snapshot-restore-proxy on Hop 2+),
// then inner TID 1, then the lowest host PID.
func selectWorkloadRootPID(procRoot string, hostPIDs []int) int {
	bestPID := 0
	bestDepth := -1
	bestIsInit := false
	fallbackPID := 0
	for _, pid := range hostPIDs {
		if pid <= 1 {
			continue
		}
		if fallbackPID == 0 || pid < fallbackPID {
			fallbackPID = pid
		}
		depth, innerTID, err := readTaskNSpid(filepath.Join(procRoot, strconv.Itoa(pid), "status"))
		if err != nil {
			continue
		}
		isInit := innerTID == 1
		if depth > bestDepth ||
			(depth == bestDepth && isInit && !bestIsInit) ||
			(depth == bestDepth && isInit == bestIsInit && (bestPID == 0 || pid < bestPID)) {
			bestPID = pid
			bestDepth = depth
			bestIsInit = isInit
		}
	}
	if bestPID > 1 {
		return bestPID
	}
	return fallbackPID
}

func enumerateTaskTIDsInPIDNS(procRoot string, hostPIDs []int, wantPIDNS string) []struct{ pid, tid int } {
	seenPID := make(map[int]struct{}, len(hostPIDs))
	seenTID := make(map[int]struct{})
	var pairs []struct{ pid, tid int }
	for _, pid := range hostPIDs {
		if pid <= 1 {
			continue
		}
		if _, dup := seenPID[pid]; dup {
			continue
		}
		seenPID[pid] = struct{}{}
		taskDir := filepath.Join(procRoot, strconv.Itoa(pid), "task")
		entries, err := os.ReadDir(taskDir)
		if err != nil {
			continue
		}
		for _, ent := range entries {
			tid, err := strconv.Atoi(ent.Name())
			if err != nil || tid <= 0 {
				continue
			}
			if _, dup := seenTID[tid]; dup {
				continue
			}
			taskNS, nsErr := readPIDNamespace(filepath.Join(taskDir, ent.Name(), "ns", "pid"))
			if nsErr != nil || taskNS != wantPIDNS {
				continue
			}
			seenTID[tid] = struct{}{}
			pairs = append(pairs, struct{ pid, tid int }{pid: pid, tid: tid})
		}
	}
	sort.Slice(pairs, func(i, j int) bool { return pairs[i].tid < pairs[j].tid })
	return pairs
}

func captureThreadAffinitiesAt(
	procRoot string,
	rootPID int,
	hostPIDs []int,
	limit int,
	getAffinity func(int) (unix.CPUSet, error),
) (map[string][]int, bool, int, int) {
	if limit <= 0 {
		limit = maxCapturedThreadAffinities
	}
	if rootPID > 0 && !slices.Contains(hostPIDs, rootPID) {
		rootPID = 0
	}
	if rootPID <= 1 {
		rootPID = selectWorkloadRootPID(procRoot, hostPIDs)
	}
	if rootPID <= 1 {
		return nil, false, 0, 0
	}
	rootNS, err := readPIDNamespace(filepath.Join(procRoot, strconv.Itoa(rootPID), "ns", "pid"))
	if err != nil {
		return nil, false, 0, rootPID
	}
	rootMask, err := getAffinity(rootPID)
	if err != nil {
		return nil, false, 0, rootPID
	}
	pairs := enumerateTaskTIDsInPIDNS(procRoot, hostPIDs, rootNS)
	out := make(map[string][]int)
	captured := 0
	truncated := false
	for _, p := range pairs {
		statusPath := filepath.Join(procRoot, strconv.Itoa(p.pid), "task", strconv.Itoa(p.tid), "status")
		innerTID, err := readInnerTIDFromStatus(statusPath)
		if err != nil {
			continue
		}
		mask, err := getAffinity(p.tid)
		if err != nil || !isStrictSubsetCPUSet(mask, rootMask) {
			continue
		}
		if captured >= limit {
			truncated = true
			break
		}
		cpuList := formatCPUList(&mask)
		if cpuList == "" {
			continue
		}
		out[cpuList] = append(out[cpuList], innerTID)
		captured++
	}
	if len(out) == 0 {
		return nil, truncated, 0, rootPID
	}
	for k := range out {
		slices.Sort(out[k])
	}
	return out, truncated, captured, rootPID
}

func restoreThreadAffinitiesAt(
	procRoot string,
	rootPID int,
	hostPIDs []int,
	saved map[string][]int,
	getAffinity func(int) (unix.CPUSet, error),
	setAffinity func(int, *unix.CPUSet) error,
) (int, int, []string, int) {
	if len(saved) == 0 {
		return 0, 0, nil, 0
	}
	var (
		restored int
		skipped  int
		warnings []string
	)
	addWarn := func(msg string) {
		if len(warnings) < maxAffinityRestoreWarnings {
			warnings = append(warnings, msg)
		}
	}
	if rootPID > 0 && !slices.Contains(hostPIDs, rootPID) {
		addWarn(fmt.Sprintf("ignoring out-of-cgroup root pid %d; falling back to container host PIDs", rootPID))
		rootPID = 0
	}
	if rootPID <= 1 {
		rootPID = selectWorkloadRootPID(procRoot, hostPIDs)
	}
	if rootPID <= 1 {
		addWarn("no valid restored host PID available for CPU affinity restore")
		return 0, countSavedAffinityTIDs(saved), warnings, 0
	}
	rootNS, err := readPIDNamespace(filepath.Join(procRoot, strconv.Itoa(rootPID), "ns", "pid"))
	if err != nil {
		addWarn(fmt.Sprintf("read pid namespace for root pid %d: %v", rootPID, err))
		return 0, countSavedAffinityTIDs(saved), warnings, rootPID
	}
	allowed, err := getAffinity(rootPID)
	if err != nil {
		addWarn(fmt.Sprintf("read allowed CPU affinity for root pid %d: %v", rootPID, err))
		return 0, countSavedAffinityTIDs(saved), warnings, rootPID
	}

	pairs := enumerateTaskTIDsInPIDNS(procRoot, hostPIDs, rootNS)
	innerToHost := make(map[int]int, len(pairs))
	for _, p := range pairs {
		statusPath := filepath.Join(procRoot, strconv.Itoa(p.pid), "task", strconv.Itoa(p.tid), "status")
		innerTID, rErr := readInnerTIDFromStatus(statusPath)
		if rErr != nil {
			continue
		}
		innerToHost[innerTID] = p.tid
	}

	keys := make([]string, 0, len(saved))
	for k := range saved {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, cpuList := range keys {
		tids := saved[cpuList]
		want, pErr := parseCPUList(cpuList)
		if pErr != nil {
			skipped += len(tids)
			addWarn(fmt.Sprintf("skip invalid saved cpu list %q: %v", cpuList, pErr))
			continue
		}
		inter, nonEmpty := intersectCPUSets(want, allowed)
		if !nonEmpty {
			skipped += len(tids)
			addWarn(fmt.Sprintf("skip saved cpu list %q: disjoint from allowed mask %q", cpuList, formatCPUList(&allowed)))
			continue
		}
		for _, innerTID := range tids {
			hostTID, ok := innerToHost[innerTID]
			if !ok {
				skipped++
				continue
			}
			if cur, gErr := getAffinity(hostTID); gErr == nil && cur == inter {
				continue
			}
			if sErr := setAffinity(hostTID, &inter); sErr != nil {
				skipped++
				addWarn(fmt.Sprintf("set affinity %q on inner tid %d (host tid %d): %v", formatCPUList(&inter), innerTID, hostTID, sErr))
				continue
			}
			restored++
		}
	}
	return restored, skipped, warnings, rootPID
}
