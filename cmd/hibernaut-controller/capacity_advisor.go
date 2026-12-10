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

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"

	"github.com/gke-labs/hibernaut/pkg/metrics"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

const (
	defaultComputeAPIBaseURL = "https://compute.googleapis.com"
	defaultMetadataURL       = "http://169.254.169.254"
	capacityCacheTTL         = 60 * time.Second
	capacityErrorLogWindow   = 1 * time.Minute
)

var computeClassGVR = schema.GroupVersionResource{
	Group:    "cloud.google.com",
	Version:  "v1",
	Resource: "computeclasses",
}

type ZoneScore struct {
	Zone                   string
	Obtainability          float64
	UptimeScore            float64
	EstimatedUptimeSeconds float64
}

type capacityCacheEntry struct {
	scores    []ZoneScore
	expiresAt time.Time
}

type computeClassCacheEntry struct {
	machineTypes []string
	flexStart    bool
	expiresAt    time.Time
}

type singleflightCall struct {
	wg  sync.WaitGroup
	val interface{}
	err error
}

type singleflightGroup struct {
	mu sync.Mutex
	m  map[string]*singleflightCall
}

func (g *singleflightGroup) Do(key string, fn func() (interface{}, error)) (interface{}, error) {
	g.mu.Lock()
	if g.m == nil {
		g.m = make(map[string]*singleflightCall)
	}
	if c, inFlight := g.m[key]; inFlight {
		g.mu.Unlock()
		c.wg.Wait()
		return c.val, c.err
	}
	c := &singleflightCall{}
	c.wg.Add(1)
	g.m[key] = c
	g.mu.Unlock()

	defer func() {
		g.mu.Lock()
		delete(g.m, key)
		g.mu.Unlock()
		c.wg.Done()
	}()
	c.val, c.err = fn()
	return c.val, c.err
}

// CapacityAdvisor queries the GCE Spot Capacity Advisor REST API
// (POST /compute/beta/projects/{project}/regions/{region}/advice/capacity)
// to score intra-region zones by real-time Spot/Flex-Start GPU obtainability and estimated uptime.
type CapacityAdvisor struct {
	enabled        bool
	computeBaseURL string
	metadataURL    string
	projectID      string
	region         string
	httpClient     *http.Client
	tokenProvider  func(context.Context) (string, error)
	dynClient      dynamic.Interface
	log            logr.Logger

	sf                singleflightGroup
	ccSF              singleflightGroup
	mu                sync.Mutex
	cache             map[string]capacityCacheEntry
	ccCache           map[string]computeClassCacheEntry
	errLogAt          map[string]time.Time
	inFlightRefresh   map[string]bool
	inFlightCCRefresh map[string]bool
	refreshSem        chan struct{}
	bgWG              sync.WaitGroup
}

func NewCapacityAdvisor(enabled bool, tokenProvider func(context.Context) (string, error), log logr.Logger) *CapacityAdvisor {
	return &CapacityAdvisor{
		enabled:           enabled,
		computeBaseURL:    defaultComputeAPIBaseURL,
		metadataURL:       defaultMetadataURL,
		httpClient:        &http.Client{Timeout: 3 * time.Second},
		tokenProvider:     tokenProvider,
		log:               log,
		cache:             make(map[string]capacityCacheEntry),
		ccCache:           make(map[string]computeClassCacheEntry),
		errLogAt:          make(map[string]time.Time),
		inFlightRefresh:   make(map[string]bool),
		inFlightCCRefresh: make(map[string]bool),
		refreshSem:        make(chan struct{}, 4),
	}
}

func (ca *CapacityAdvisor) recordColdCacheError(region, provisioningModel string, machineTypes []string, err error) {
	if ca == nil || err == nil {
		return
	}
	metrics.IncCapacityAdvisorError()
	now := time.Now()
	logKey := region + ":" + provisioningModel
	shouldLog := false
	ca.mu.Lock()
	if ca.errLogAt == nil {
		ca.errLogAt = make(map[string]time.Time)
	}
	if last, seen := ca.errLogAt[logKey]; !seen || now.Sub(last) >= capacityErrorLogWindow {
		ca.errLogAt[logKey] = now
		shouldLog = true
	}
	ca.mu.Unlock()
	if shouldLog {
		ca.log.Error(err, "Cold-cache GCE Capacity Advisor query failed; admitting Pod without zone preference",
			"region", region,
			"provisioningModel", provisioningModel,
			"machineTypes", machineTypes,
		)
	}
}

// SetDynamicClient wires a Kubernetes dynamic client so custom cloud.google.com/v1
// ComputeClass CRs referenced by pods can be inspected for Spot GPU machine types.
func (ca *CapacityAdvisor) SetDynamicClient(dynClient dynamic.Interface) {
	if ca == nil {
		return
	}
	ca.mu.Lock()
	ca.dynClient = dynClient
	ca.mu.Unlock()
}

func regionFromZoneOrLocation(loc string) string {
	loc = strings.TrimSpace(loc)
	if idx := strings.LastIndex(loc, "/zones/"); idx >= 0 {
		loc = loc[idx+len("/zones/"):]
	}
	parts := strings.Split(loc, "-")
	if len(parts) >= 3 && len(parts[len(parts)-1]) == 1 {
		return strings.Join(parts[:len(parts)-1], "-")
	}
	return loc
}

func zoneShortName(rawZone string) string {
	rawZone = strings.TrimSpace(rawZone)
	if idx := strings.LastIndex(rawZone, "/"); idx >= 0 {
		return rawZone[idx+1:]
	}
	return rawZone
}

func requestedGPUCount(pod *corev1.Pod) int64 {
	if pod == nil {
		return 0
	}
	var total int64
	for _, c := range pod.Spec.Containers {
		if q, ok := c.Resources.Limits[corev1.ResourceName("nvidia.com/gpu")]; ok && q.Value() > 0 {
			total += q.Value()
			continue
		}
		if q, ok := c.Resources.Requests[corev1.ResourceName("nvidia.com/gpu")]; ok && q.Value() > 0 {
			total += q.Value()
		}
	}
	return total
}

func inferMachineTypesForPod(pod *corev1.Pod) []string {
	if !workload.PodRequestsGPUs(pod) {
		return nil
	}
	if mt := strings.TrimSpace(pod.Spec.NodeSelector["node.kubernetes.io/instance-type"]); mt != "" {
		return []string{mt}
	}
	if mt := strings.TrimSpace(pod.Spec.NodeSelector["beta.kubernetes.io/instance-type"]); mt != "" {
		return []string{mt}
	}

	gpus := requestedGPUCount(pod)
	if gpus <= 0 {
		return nil
	}

	switch strings.TrimSpace(pod.Spec.NodeSelector["cloud.google.com/compute-class"]) {
	case "hibernaut-spot-l4", "hibernaut-flex-start-l4":
		return l4ShapesForGPUs(gpus)
	case "hibernaut-spot-rtx-pro-6000", "hibernaut-spot-g4", "hibernaut-flex-start-rtx-pro-6000", "hibernaut-flex-start-g4":
		return g4ShapesForGPUs(gpus)
	case "hibernaut-spot-a100", "hibernaut-flex-start-a100":
		return a100ShapesForGPUs(gpus)
	case "hibernaut-spot-a100-mega", "hibernaut-flex-start-a100-mega":
		return a100MegaShapesForGPUs(gpus)
	case "hibernaut-spot-a100-80gb", "hibernaut-flex-start-a100-80gb":
		return a100UltraShapesForGPUs(gpus)
	case "hibernaut-spot-h100", "hibernaut-flex-start-h100":
		return h100ShapesForGPUs(gpus)
	case "hibernaut-spot-h100-mega", "hibernaut-flex-start-h100-mega":
		return h100MegaShapesForGPUs(gpus)
	case "hibernaut-spot-h200", "hibernaut-flex-start-h200":
		return h200ShapesForGPUs(gpus)
	case "hibernaut-spot-b200", "hibernaut-flex-start-b200":
		return b200ShapesForGPUs(gpus)
	}

	return shapesForAccelerator(pod.Spec.NodeSelector["cloud.google.com/gke-accelerator"], gpus)
}

func shapesForAccelerator(accel string, gpus int64) []string {
	switch strings.TrimSpace(accel) {
	case "nvidia-l4":
		return l4ShapesForGPUs(gpus)
	case "nvidia-rtx-pro-6000":
		return g4ShapesForGPUs(gpus)
	case "nvidia-tesla-a100":
		return a100ShapesForGPUs(gpus)
	case "nvidia-a100-80gb":
		return a100UltraShapesForGPUs(gpus)
	case "nvidia-h100-80gb":
		return h100ShapesForGPUs(gpus)
	case "nvidia-h100-mega-80gb":
		return h100MegaShapesForGPUs(gpus)
	case "nvidia-h200-141gb":
		return h200ShapesForGPUs(gpus)
	case "nvidia-b200":
		return b200ShapesForGPUs(gpus)
	}
	return nil
}

func shapesForMachineFamily(family, gpuType string, gpus int64) []string {
	if s := shapesForAccelerator(gpuType, gpus); len(s) > 0 {
		return s
	}
	switch strings.ToLower(strings.TrimSpace(family)) {
	case "g2":
		return l4ShapesForGPUs(gpus)
	case "g4":
		return g4ShapesForGPUs(gpus)
	case "a2":
		return a100ShapesForGPUs(gpus)
	case "a3":
		return h100ShapesForGPUs(gpus)
	case "a4":
		return b200ShapesForGPUs(gpus)
	}
	return nil
}

func l4ShapesForGPUs(gpus int64) []string {
	switch {
	case gpus >= 8:
		return []string{"g2-standard-96"}
	case gpus >= 4:
		return []string{"g2-standard-48", "g2-standard-96"}
	case gpus >= 2:
		return []string{"g2-standard-24", "g2-standard-48"}
	default:
		return []string{"g2-standard-12", "g2-standard-16", "g2-standard-8", "g2-standard-4"}
	}
}

func g4ShapesForGPUs(gpus int64) []string {
	switch {
	case gpus >= 8:
		return []string{"g4-standard-384"}
	case gpus >= 4:
		return []string{"g4-standard-192"}
	case gpus >= 2:
		return []string{"g4-standard-96"}
	default:
		return []string{"g4-standard-48"}
	}
}

func a100ShapesForGPUs(gpus int64) []string {
	switch {
	case gpus > 8:
		return []string{"a2-megagpu-16g"}
	case gpus >= 8:
		return []string{"a2-highgpu-8g", "a2-ultragpu-8g"}
	case gpus >= 4:
		return []string{"a2-highgpu-4g", "a2-ultragpu-4g"}
	case gpus >= 2:
		return []string{"a2-highgpu-2g", "a2-ultragpu-2g"}
	default:
		return []string{"a2-highgpu-1g", "a2-ultragpu-1g"}
	}
}

func a100MegaShapesForGPUs(gpus int64) []string {
	if gpus > 16 {
		return nil
	}
	return []string{"a2-megagpu-16g"}
}

func a100UltraShapesForGPUs(gpus int64) []string {
	switch {
	case gpus > 8:
		return nil
	case gpus >= 8:
		return []string{"a2-ultragpu-8g"}
	case gpus >= 4:
		return []string{"a2-ultragpu-4g"}
	case gpus >= 2:
		return []string{"a2-ultragpu-2g"}
	default:
		return []string{"a2-ultragpu-1g"}
	}
}

func h100ShapesForGPUs(gpus int64) []string {
	switch {
	case gpus > 8:
		return nil
	case gpus >= 8:
		return []string{"a3-highgpu-8g"}
	case gpus >= 4:
		return []string{"a3-highgpu-4g"}
	case gpus >= 2:
		return []string{"a3-highgpu-2g"}
	default:
		return []string{"a3-highgpu-1g"}
	}
}

func h100MegaShapesForGPUs(gpus int64) []string {
	if gpus > 8 {
		return nil
	}
	return []string{"a3-megagpu-8g"}
}

func h200ShapesForGPUs(gpus int64) []string {
	if gpus > 8 {
		return nil
	}
	return []string{"a3-ultragpu-8g"}
}

func b200ShapesForGPUs(gpus int64) []string {
	if gpus > 8 {
		return nil
	}
	return []string{"a4-highgpu-8g"}
}

func podExplicitlyRequestsFlexStart(pod *corev1.Pod) bool {
	if pod == nil {
		return false
	}
	if strings.EqualFold(strings.TrimSpace(pod.Spec.NodeSelector["cloud.google.com/gke-provisioning"]), "flex-start") {
		return true
	}
	if strings.EqualFold(strings.TrimSpace(pod.Labels["cloud.google.com/gke-provisioning"]), "flex-start") {
		return true
	}
	if cc := strings.TrimSpace(pod.Spec.NodeSelector["cloud.google.com/compute-class"]); strings.HasPrefix(cc, "hibernaut-flex-start-") {
		return true
	}
	if pc := strings.ToLower(strings.TrimSpace(pod.Annotations["provreq.kueue.x-k8s.io/provisioning-class-name"])); strings.Contains(pc, "dws") || strings.Contains(pc, "flex-start") {
		return true
	}
	return false
}

func computeClassIsPureFlexStart(obj *unstructured.Unstructured) bool {
	if obj == nil {
		return false
	}
	priorities, found, err := unstructured.NestedSlice(obj.Object, "spec", "priorities")
	if err != nil || !found || len(priorities) == 0 {
		return false
	}
	hasFlex := false
	for _, rawP := range priorities {
		pm, ok := rawP.(map[string]interface{})
		if !ok {
			continue
		}
		if spotVal, hasSpot := pm["spot"].(bool); hasSpot && spotVal {
			return false
		}
		if fsMap, ok := pm["flexStart"].(map[string]interface{}); ok {
			if en, ok := fsMap["enabled"].(bool); ok && en {
				hasFlex = true
			}
		}
	}
	return hasFlex
}

func (ca *CapacityAdvisor) lookupComputeClassMachineTypes(ctx context.Context, ccName string, requestedGPUs int64, forceFlexStart bool) ([]string, bool) {
	ccName = strings.TrimSpace(ccName)
	if ca == nil || ccName == "" {
		return nil, forceFlexStart
	}
	cacheKey := fmt.Sprintf("%s:%d:%t", ccName, requestedGPUs, forceFlexStart)
	ca.mu.Lock()
	dynClient := ca.dynClient
	var staleEntry computeClassCacheEntry
	var hasStale bool
	if entry, ok := ca.ccCache[cacheKey]; ok {
		if time.Now().Before(entry.expiresAt) {
			ca.mu.Unlock()
			return entry.machineTypes, entry.flexStart
		}
		staleEntry = entry
		hasStale = len(entry.machineTypes) > 0
	}
	ca.mu.Unlock()
	if dynClient == nil {
		if hasStale {
			return staleEntry.machineTypes, staleEntry.flexStart
		}
		return nil, forceFlexStart
	}

	val, err := ca.ccSF.Do(cacheKey, func() (interface{}, error) {
		ca.mu.Lock()
		if entry, ok := ca.ccCache[cacheKey]; ok && time.Now().Before(entry.expiresAt) {
			ca.mu.Unlock()
			return entry, nil
		}
		curDyn := ca.dynClient
		ca.mu.Unlock()
		if curDyn == nil {
			return nil, fmt.Errorf("no dynamic client")
		}
		lookupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 1500*time.Millisecond)
		defer cancel()
		obj, gErr := curDyn.Resource(computeClassGVR).Get(lookupCtx, ccName, metav1.GetOptions{})
		if gErr != nil || obj == nil {
			if gErr == nil {
				gErr = fmt.Errorf("computeclass %s not found", ccName)
			}
			return nil, gErr
		}
		isFlex := forceFlexStart || computeClassIsPureFlexStart(obj)
		mts := extractMachineTypesFromComputeClassForModel(obj, requestedGPUs, isFlex)
		entry := computeClassCacheEntry{
			machineTypes: mts,
			flexStart:    isFlex,
			expiresAt:    time.Now().Add(capacityCacheTTL),
		}
		ca.mu.Lock()
		ca.ccCache[cacheKey] = entry
		ca.mu.Unlock()
		return entry, nil
	})
	if err != nil {
		if hasStale {
			return staleEntry.machineTypes, staleEntry.flexStart
		}
		return nil, forceFlexStart
	}
	entry := val.(computeClassCacheEntry)
	return entry.machineTypes, entry.flexStart
}

func extractMachineTypesFromComputeClass(obj *unstructured.Unstructured, requestedGPUs int64) []string {
	return extractMachineTypesFromComputeClassForModel(obj, requestedGPUs, false)
}

func extractMachineTypesFromComputeClassForModel(obj *unstructured.Unstructured, requestedGPUs int64, allowNonSpotFirst bool) []string {
	if obj == nil {
		return nil
	}
	priorities, found, err := unstructured.NestedSlice(obj.Object, "spec", "priorities")
	if err != nil || !found {
		return nil
	}
	seen := make(map[string]bool)
	var out []string
	addMT := func(mt string) {
		mt = strings.TrimSpace(mt)
		if mt != "" && !seen[mt] {
			seen[mt] = true
			out = append(out, mt)
		}
	}
	collect := func(allowNonSpot bool) {
		for _, rawP := range priorities {
			pm, ok := rawP.(map[string]interface{})
			if !ok {
				continue
			}
			if !allowNonSpot {
				if spotVal, hasSpot := pm["spot"].(bool); hasSpot && !spotVal {
					continue
				}
			}
			var prioGPUCount int64
			var prioGPUType string
			if gpuMap, ok := pm["gpu"].(map[string]interface{}); ok {
				if t, ok := gpuMap["type"].(string); ok {
					prioGPUType = strings.TrimSpace(t)
				}
				switch cnt := gpuMap["count"].(type) {
				case int64:
					prioGPUCount = cnt
				case float64:
					prioGPUCount = int64(cnt)
				case int:
					prioGPUCount = int64(cnt)
				}
			}
			if requestedGPUs > 0 && prioGPUCount > 0 && prioGPUCount < requestedGPUs {
				continue
			}
			effectiveGPUs := requestedGPUs
			if effectiveGPUs <= 0 {
				effectiveGPUs = max(int64(1), prioGPUCount)
			}
			if mt, ok := pm["machineType"].(string); ok && strings.TrimSpace(mt) != "" {
				addMT(mt)
				continue
			}
			mf, _ := pm["machineFamily"].(string)
			for _, inferred := range shapesForMachineFamily(mf, prioGPUType, effectiveGPUs) {
				addMT(inferred)
			}
		}
	}
	if allowNonSpotFirst {
		collect(true)
		return out
	}
	collect(false)
	if len(out) == 0 {
		// DWS Flex-Start ComputeClasses set spot: false across all priorities; include
		// non-Spot priorities when no Spot priority matched so Flex-Start classes still resolve.
		collect(true)
	}
	return out
}

func parseEstimatedUptimeSeconds(raw json.RawMessage) float64 {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return 0
	}
	var strVal string
	if json.Unmarshal(raw, &strVal) == nil {
		strVal = strings.TrimSpace(strVal)
		if d, err := time.ParseDuration(strVal); err == nil && d > 0 {
			return d.Seconds()
		}
		if strings.HasSuffix(strVal, "s") {
			if v, err := strconv.ParseFloat(strings.TrimSuffix(strVal, "s"), 64); err == nil && v > 0 {
				return v
			}
		}
		if v, err := strconv.ParseFloat(strVal, 64); err == nil && v > 0 {
			return v
		}
		return 0
	}
	var numVal float64
	if json.Unmarshal(raw, &numVal) == nil && numVal > 0 {
		return numVal
	}
	var objVal struct {
		Seconds json.RawMessage `json:"seconds"`
	}
	if json.Unmarshal(raw, &objVal) == nil && len(objVal.Seconds) > 0 {
		return parseEstimatedUptimeSeconds(objVal.Seconds)
	}
	return 0
}

func podPinsExplicitZone(pod *corev1.Pod) bool {
	if pod == nil {
		return false
	}
	if pod.Spec.NodeSelector["topology.kubernetes.io/zone"] != "" ||
		pod.Spec.NodeSelector["failure-domain.beta.kubernetes.io/zone"] != "" {
		return true
	}
	return false
}

func (ca *CapacityAdvisor) ensureProjectAndRegion(ctx context.Context) (string, string, error) {
	ca.mu.Lock()
	proj, reg := ca.projectID, ca.region
	ca.mu.Unlock()
	if proj != "" && reg != "" {
		return proj, reg, nil
	}

	fetchMeta := func(rel string) (string, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(ca.metadataURL, "/")+rel, nil)
		if err != nil {
			return "", err
		}
		req.Header.Set("Metadata-Flavor", "Google")
		resp, err := ca.httpClient.Do(req)
		if err != nil {
			return "", err
		}
		defer resp.Body.Close()
		b, err := io.ReadAll(resp.Body)
		if err != nil || resp.StatusCode != http.StatusOK {
			return "", fmt.Errorf("metadata %s HTTP %d", rel, resp.StatusCode)
		}
		return strings.TrimSpace(string(b)), nil
	}

	if proj == "" {
		p, err := fetchMeta("/computeMetadata/v1/project/project-id")
		if err != nil {
			return "", "", err
		}
		proj = p
	}
	if reg == "" {
		if loc, err := fetchMeta("/computeMetadata/v1/instance/attributes/cluster-location"); err == nil && loc != "" {
			reg = regionFromZoneOrLocation(loc)
		} else if z, zErr := fetchMeta("/computeMetadata/v1/instance/zone"); zErr == nil && z != "" {
			reg = regionFromZoneOrLocation(z)
		}
	}
	if proj == "" || reg == "" {
		return "", "", fmt.Errorf("unable to determine GCE project/region")
	}

	ca.mu.Lock()
	ca.projectID = proj
	ca.region = reg
	ca.mu.Unlock()
	return proj, reg, nil
}

func normalizeAdvisorProvisioningModel(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "flex-start", "dws_flex_start", "flex_start":
		return "DWS_FLEX_START"
	default:
		return "SPOT"
	}
}

// RecommendZones queries GCE Capacity Advisor for Spot provisioning of the given machine types
// (with 60s TTL cache, singleflight deduplication, and stale-cache-on-error fallback)
// and returns zones sorted descending by obtainability score.
func (ca *CapacityAdvisor) RecommendZones(ctx context.Context, machineTypes []string) []ZoneScore {
	return ca.RecommendZonesForProvisioningModel(ctx, machineTypes, "spot")
}

// RecommendZonesForProvisioningModel queries GCE Capacity Advisor for the given machine types and
// provisioning model ("spot" -> "SPOT", "flex-start" -> "DWS_FLEX_START" with fallback to "FLEX_START").
func (ca *CapacityAdvisor) RecommendZonesForProvisioningModel(ctx context.Context, machineTypes []string, provisioningModel string) []ZoneScore {
	if ca == nil || !ca.enabled || len(machineTypes) == 0 || ca.tokenProvider == nil {
		return nil
	}

	apiModel := normalizeAdvisorProvisioningModel(provisioningModel)
	sortedMT := append([]string(nil), machineTypes...)
	sort.Strings(sortedMT)

	proj, region, err := ca.ensureProjectAndRegion(ctx)
	if err != nil {
		ca.mu.Lock()
		cachedReg := ca.region
		if cachedReg != "" {
			key := cachedReg + ":" + apiModel + ":" + strings.Join(sortedMT, ",")
			if entry, ok := ca.cache[key]; ok && len(entry.scores) > 0 {
				ca.mu.Unlock()
				return entry.scores
			}
		}
		ca.mu.Unlock()
		ca.recordColdCacheError("metadata", apiModel, sortedMT, err)
		return nil
	}

	cacheKey := region + ":" + apiModel + ":" + strings.Join(sortedMT, ",")

	ca.mu.Lock()
	var staleScores []ZoneScore
	if entry, ok := ca.cache[cacheKey]; ok {
		if time.Now().Before(entry.expiresAt) {
			ca.mu.Unlock()
			return entry.scores
		}
		if len(entry.scores) > 0 {
			staleScores = entry.scores
		}
	}
	ca.mu.Unlock()

	val, sfErr := ca.sf.Do(cacheKey, func() (interface{}, error) {
		ca.mu.Lock()
		prevEntry, hadPrior := ca.cache[cacheKey]
		if hadPrior && time.Now().Before(prevEntry.expiresAt) {
			ca.mu.Unlock()
			return prevEntry.scores, nil
		}
		isColdCache := !hadPrior || len(prevEntry.scores) == 0
		ca.mu.Unlock()
		recordUpstreamErr := func(err error) (interface{}, error) {
			if isColdCache {
				ca.recordColdCacheError(region, apiModel, sortedMT, err)
			}
			return nil, err
		}

		reqCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer cancel()

		tok, tErr := ca.tokenProvider(reqCtx)
		if tErr != nil || tok == "" {
			if tErr == nil {
				tErr = fmt.Errorf("empty capacity advisor bearer token")
			}
			return recordUpstreamErr(tErr)
		}

		doQuery := func(modelName string) (int, []byte, error) {
			selectionName := "spot-gpu"
			if modelName != "SPOT" {
				selectionName = "flex-start-gpu"
			}
			reqPayload := map[string]interface{}{
				"instanceProperties": map[string]interface{}{
					"scheduling": map[string]string{
						"provisioningModel": modelName,
					},
				},
				"instanceFlexibilityPolicy": map[string]interface{}{
					"instanceSelections": map[string]interface{}{
						selectionName: map[string]interface{}{
							"machineTypes": sortedMT,
						},
					},
				},
				"distributionPolicy": map[string]string{
					"targetShape": "ANY_SINGLE_ZONE",
				},
				"size": 1,
			}
			bodyBytes, mErr := json.Marshal(reqPayload)
			if mErr != nil {
				return 0, nil, mErr
			}
			advURL := fmt.Sprintf("%s/compute/beta/projects/%s/regions/%s/advice/capacity?alt=json",
				strings.TrimRight(ca.computeBaseURL, "/"), proj, region)
			req, rErr := http.NewRequestWithContext(reqCtx, http.MethodPost, advURL, bytes.NewReader(bodyBytes))
			if rErr != nil {
				return 0, nil, rErr
			}
			req.Header.Set("Authorization", "Bearer "+tok)
			req.Header.Set("Content-Type", "application/json")
			resp, dErr := ca.httpClient.Do(req)
			if dErr != nil {
				return 0, nil, dErr
			}
			defer resp.Body.Close()
			respBytes, bErr := io.ReadAll(resp.Body)
			if bErr != nil {
				return resp.StatusCode, nil, bErr
			}
			return resp.StatusCode, respBytes, nil
		}

		statusCode, respBytes, qErr := doQuery(apiModel)
		if qErr == nil && statusCode == http.StatusBadRequest && apiModel == "DWS_FLEX_START" {
			statusCode, respBytes, qErr = doQuery("FLEX_START")
		}
		if qErr != nil {
			return recordUpstreamErr(qErr)
		}
		if statusCode != http.StatusOK {
			return recordUpstreamErr(fmt.Errorf("capacity advisor HTTP %d", statusCode))
		}

		var parsed struct {
			Recommendations []struct {
				EstimatedUptime json.RawMessage `json:"estimatedUptime"`
				Scores          struct {
					Obtainability   float64         `json:"obtainability"`
					UptimeScore     float64         `json:"uptimeScore"`
					EstimatedUptime json.RawMessage `json:"estimatedUptime"`
				} `json:"scores"`
				Shards []struct {
					Zone string `json:"zone"`
				} `json:"shards"`
			} `json:"recommendations"`
		}
		if uErr := json.Unmarshal(respBytes, &parsed); uErr != nil {
			return recordUpstreamErr(uErr)
		}

		var scores []ZoneScore
		bestByZone := make(map[string]ZoneScore)
		for _, rec := range parsed.Recommendations {
			estUptime := parseEstimatedUptimeSeconds(rec.EstimatedUptime)
			if estUptime <= 0 {
				estUptime = parseEstimatedUptimeSeconds(rec.Scores.EstimatedUptime)
			}
			for _, shard := range rec.Shards {
				z := zoneShortName(shard.Zone)
				if z == "" {
					continue
				}
				existing, exists := bestByZone[z]
				better := !exists ||
					rec.Scores.Obtainability > existing.Obtainability ||
					(rec.Scores.Obtainability == existing.Obtainability && estUptime > existing.EstimatedUptimeSeconds) ||
					(rec.Scores.Obtainability == existing.Obtainability && estUptime == existing.EstimatedUptimeSeconds && rec.Scores.UptimeScore > existing.UptimeScore)
				if better {
					bestByZone[z] = ZoneScore{
						Zone:                   z,
						Obtainability:          rec.Scores.Obtainability,
						UptimeScore:            rec.Scores.UptimeScore,
						EstimatedUptimeSeconds: estUptime,
					}
				}
			}
		}
		for _, zs := range bestByZone {
			scores = append(scores, zs)
		}
		sort.Slice(scores, func(i, j int) bool {
			if scores[i].Obtainability != scores[j].Obtainability {
				return scores[i].Obtainability > scores[j].Obtainability
			}
			if scores[i].EstimatedUptimeSeconds != scores[j].EstimatedUptimeSeconds {
				return scores[i].EstimatedUptimeSeconds > scores[j].EstimatedUptimeSeconds
			}
			if scores[i].UptimeScore != scores[j].UptimeScore {
				return scores[i].UptimeScore > scores[j].UptimeScore
			}
			return scores[i].Zone < scores[j].Zone
		})

		ca.mu.Lock()
		ca.cache[cacheKey] = capacityCacheEntry{
			scores:    scores,
			expiresAt: time.Now().Add(capacityCacheTTL),
		}
		ca.mu.Unlock()

		if len(scores) > 0 {
			ca.log.Info("Retrieved GCE Capacity Advisor zone scores",
				"region", region,
				"provisioningModel", apiModel,
				"machineTypes", sortedMT,
				"topZone", scores[0].Zone,
				"topObtainability", scores[0].Obtainability,
				"topEstimatedUptimeSec", scores[0].EstimatedUptimeSeconds,
			)
		}
		return scores, nil
	})
	if sfErr != nil {
		if len(staleScores) > 0 {
			ca.log.Info("Serving stale GCE Capacity Advisor zone scores after upstream refresh error",
				"region", region,
				"provisioningModel", apiModel,
				"machineTypes", sortedMT,
				"error", sfErr.Error(),
			)
			return staleScores
		}
		return nil
	}
	scores, _ := val.([]ZoneScore)
	return scores
}

func (ca *CapacityAdvisor) resolveMachineTypesAndModelForPod(ctx context.Context, pod *corev1.Pod) ([]string, string) {
	if !workload.PodRequestsGPUs(pod) {
		return nil, "spot"
	}
	isFlex := podExplicitlyRequestsFlexStart(pod)
	var mts []string
	if ca != nil {
		if ccName := strings.TrimSpace(pod.Spec.NodeSelector["cloud.google.com/compute-class"]); ccName != "" {
			var ccFlex bool
			mts, ccFlex = ca.lookupComputeClassMachineTypes(ctx, ccName, requestedGPUCount(pod), isFlex)
			if ccFlex {
				isFlex = true
			}
		}
	}
	if len(mts) == 0 {
		mts = inferMachineTypesForPod(pod)
	}
	if isFlex {
		return mts, "flex-start"
	}
	return mts, "spot"
}

func (ca *CapacityAdvisor) resolveMachineTypesForPod(ctx context.Context, pod *corev1.Pod) []string {
	mts, _ := ca.resolveMachineTypesAndModelForPod(ctx, pod)
	return mts
}

func buildPreferredZoneTerms(scores []ZoneScore) []corev1.PreferredSchedulingTerm {
	if len(scores) == 0 {
		return nil
	}
	terms := make([]corev1.PreferredSchedulingTerm, 0, len(scores))
	for _, zs := range scores {
		weight := int32(math.Round(zs.Obtainability * 100))
		if weight < 1 {
			weight = 1
		}
		if weight > 100 {
			weight = 100
		}
		terms = append(terms, corev1.PreferredSchedulingTerm{
			Weight: weight,
			Preference: corev1.NodeSelectorTerm{
				MatchExpressions: []corev1.NodeSelectorRequirement{
					{
						Key:      "topology.kubernetes.io/zone",
						Operator: corev1.NodeSelectorOpIn,
						Values:   []string{zs.Zone},
					},
				},
			},
		})
	}
	return terms
}

func (ca *CapacityAdvisor) triggerAsyncZoneRefresh(sortedMT []string, apiModel string) {
	if ca == nil || !ca.enabled || len(sortedMT) == 0 || ca.tokenProvider == nil {
		return
	}
	dedupKey := apiModel + ":" + strings.Join(sortedMT, ",")
	ca.mu.Lock()
	if ca.inFlightRefresh == nil {
		ca.inFlightRefresh = make(map[string]bool)
	}
	if ca.inFlightRefresh[dedupKey] {
		ca.mu.Unlock()
		return
	}
	if ca.refreshSem == nil {
		ca.refreshSem = make(chan struct{}, 4)
	}
	sem := ca.refreshSem
	select {
	case sem <- struct{}{}:
	default:
		ca.mu.Unlock()
		return
	}
	ca.inFlightRefresh[dedupKey] = true
	ca.bgWG.Add(1)
	ca.mu.Unlock()

	mtsCopy := append([]string(nil), sortedMT...)
	go func() {
		defer ca.bgWG.Done()
		defer func() {
			ca.mu.Lock()
			delete(ca.inFlightRefresh, dedupKey)
			ca.mu.Unlock()
			<-sem
		}()
		bgCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = ca.RecommendZonesForProvisioningModel(bgCtx, mtsCopy, apiModel)
	}()
}

func (ca *CapacityAdvisor) triggerAsyncComputeClassAndZoneRefresh(ccName string, requestedGPUs int64, forceFlexStart bool) {
	if ca == nil || !ca.enabled || strings.TrimSpace(ccName) == "" {
		return
	}
	dedupKey := fmt.Sprintf("%s:%d:%t", ccName, requestedGPUs, forceFlexStart)
	ca.mu.Lock()
	if ca.dynClient == nil {
		ca.mu.Unlock()
		return
	}
	if ca.inFlightCCRefresh == nil {
		ca.inFlightCCRefresh = make(map[string]bool)
	}
	if ca.inFlightCCRefresh[dedupKey] {
		ca.mu.Unlock()
		return
	}
	if ca.refreshSem == nil {
		ca.refreshSem = make(chan struct{}, 4)
	}
	sem := ca.refreshSem
	select {
	case sem <- struct{}{}:
	default:
		ca.mu.Unlock()
		return
	}
	ca.inFlightCCRefresh[dedupKey] = true
	ca.bgWG.Add(1)
	ca.mu.Unlock()

	go func() {
		defer ca.bgWG.Done()
		defer func() {
			ca.mu.Lock()
			delete(ca.inFlightCCRefresh, dedupKey)
			ca.mu.Unlock()
			<-sem
		}()
		bgCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		mts, isFlex := ca.lookupComputeClassMachineTypes(bgCtx, ccName, requestedGPUs, forceFlexStart)
		if len(mts) > 0 && ca.tokenProvider != nil {
			model := "spot"
			if isFlex {
				model = "flex-start"
			}
			_ = ca.RecommendZonesForProvisioningModel(bgCtx, mts, model)
		}
	}()
}

// RecommendZonesForProvisioningModelNonBlocking returns fresh or stale cached GCE Capacity Advisor
// zone scores immediately without blocking the caller on GCE metadata or REST network I/O. On a
// cold miss or expired cache entry, it schedules a bounded deduplicated background refresh.
func (ca *CapacityAdvisor) RecommendZonesForProvisioningModelNonBlocking(machineTypes []string, provisioningModel string) []ZoneScore {
	if ca == nil || !ca.enabled || len(machineTypes) == 0 || ca.tokenProvider == nil {
		return nil
	}
	apiModel := normalizeAdvisorProvisioningModel(provisioningModel)
	sortedMT := append([]string(nil), machineTypes...)
	sort.Strings(sortedMT)

	ca.mu.Lock()
	proj, region := ca.projectID, ca.region
	if proj != "" && region != "" {
		cacheKey := region + ":" + apiModel + ":" + strings.Join(sortedMT, ",")
		if entry, ok := ca.cache[cacheKey]; ok {
			if time.Now().Before(entry.expiresAt) {
				scores := entry.scores
				ca.mu.Unlock()
				return scores
			}
			if len(entry.scores) > 0 {
				stale := entry.scores
				ca.mu.Unlock()
				ca.triggerAsyncZoneRefresh(sortedMT, apiModel)
				return stale
			}
		}
	}
	ca.mu.Unlock()

	ca.triggerAsyncZoneRefresh(sortedMT, apiModel)
	return nil
}

// PreferredZoneTermsForPod builds Kubernetes PreferredSchedulingTerms weighted 1..100 from
// real-time GCE Capacity Advisor obtainability scores (synchronous on cold cache miss).
// 0-GPU Pods are a strict no-op (no ComputeClass lookups, token calls, or GCE advice RPCs).
func (ca *CapacityAdvisor) PreferredZoneTermsForPod(ctx context.Context, pod *corev1.Pod) []corev1.PreferredSchedulingTerm {
	if ca == nil || !ca.enabled || !workload.PodRequestsGPUs(pod) || podPinsExplicitZone(pod) {
		return nil
	}
	mts, model := ca.resolveMachineTypesAndModelForPod(ctx, pod)
	if len(mts) == 0 {
		return nil
	}
	return buildPreferredZoneTerms(ca.RecommendZonesForProvisioningModel(ctx, mts, model))
}

// PreferredZoneTermsForPodNonBlocking builds Kubernetes PreferredSchedulingTerms from cached GCE
// Capacity Advisor zone scores for the Pod admission webhook hot path. On a cold or stale cache
// entry it schedules a bounded deduplicated background refresh and returns immediately (stale
// cached terms or nil on cold miss) so Pod admission never blocks on GCE REST calls.
// 0-GPU Pods are a strict no-op (no ComputeClass lookups, token calls, or GCE advice RPCs).
func (ca *CapacityAdvisor) PreferredZoneTermsForPodNonBlocking(pod *corev1.Pod) []corev1.PreferredSchedulingTerm {
	if ca == nil || !ca.enabled || !workload.PodRequestsGPUs(pod) || podPinsExplicitZone(pod) {
		return nil
	}
	explicitFlex := podExplicitlyRequestsFlexStart(pod)
	isFlex := explicitFlex
	var mts []string
	if ccName := strings.TrimSpace(pod.Spec.NodeSelector["cloud.google.com/compute-class"]); ccName != "" {
		reqGPUs := requestedGPUCount(pod)
		cacheKey := fmt.Sprintf("%s:%d:%t", ccName, reqGPUs, explicitFlex)
		ca.mu.Lock()
		entry, ok := ca.ccCache[cacheKey]
		hasDyn := ca.dynClient != nil
		ca.mu.Unlock()
		if ok {
			mts = entry.machineTypes
			if entry.flexStart {
				isFlex = true
			}
			if !time.Now().Before(entry.expiresAt) && hasDyn {
				ca.triggerAsyncComputeClassAndZoneRefresh(ccName, reqGPUs, explicitFlex)
			}
		} else if hasDyn {
			ca.triggerAsyncComputeClassAndZoneRefresh(ccName, reqGPUs, explicitFlex)
		}
	}
	if len(mts) == 0 {
		mts = inferMachineTypesForPod(pod)
	}
	if len(mts) == 0 {
		return nil
	}
	model := "spot"
	if isFlex {
		model = "flex-start"
	}
	return buildPreferredZoneTerms(ca.RecommendZonesForProvisioningModelNonBlocking(mts, model))
}
