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
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"

	"github.com/gke-labs/hibernaut/pkg/gang"
	"github.com/gke-labs/hibernaut/pkg/internalauth"
)

type gangPodIdentity struct {
	id    string
	index int
	size  int
	vip   string
	gen   uint64
}

func isGangPod(pod *corev1.Pod) bool {
	return pod != nil && pod.Annotations != nil && strings.TrimSpace(pod.Annotations[gang.AnnGangID]) != ""
}

func parsePodGangIdentity(pod *corev1.Pod) (gangPodIdentity, bool) {
	if !isGangPod(pod) {
		return gangPodIdentity{}, false
	}
	id := strings.TrimSpace(pod.Annotations[gang.AnnGangID])
	idx, err := strconv.Atoi(strings.TrimSpace(pod.Annotations[gang.AnnGangIndex]))
	if err != nil || idx < 0 {
		return gangPodIdentity{}, false
	}
	size, err := strconv.Atoi(strings.TrimSpace(pod.Annotations[gang.AnnGangSize]))
	if err != nil || size <= idx {
		return gangPodIdentity{}, false
	}
	vip := strings.TrimSpace(pod.Annotations[gang.AnnGangVIP])
	if vip == "" {
		return gangPodIdentity{}, false
	}
	gen, err := strconv.ParseUint(strings.TrimSpace(pod.Annotations[gang.AnnGangGen]), 10, 64)
	if err != nil {
		gen = 1
	}
	return gangPodIdentity{
		id:    id,
		index: idx,
		size:  size,
		vip:   vip,
		gen:   gen,
	}, true
}

func parsePodDirective(pod *corev1.Pod) (*gang.Directive, bool) {
	if pod == nil || pod.Annotations == nil {
		return nil, false
	}
	raw := strings.TrimSpace(pod.Annotations[gang.AnnGangDirective])
	if raw == "" {
		return nil, false
	}
	var dir gang.Directive
	if err := json.Unmarshal([]byte(raw), &dir); err != nil || dir.V != gang.DirectiveVersion || dir.Gang == "" {
		return nil, false
	}
	return &dir, true
}

func (a *HibernautAgent) callGangCutRequest(
	ctx context.Context,
	pod *corev1.Pod,
	id string,
	index int,
	gen uint64,
	reason string,
	deadlineUnix int64,
) (gang.RPCResponse, int, error) {
	return a.callGangCutRequestWithEstimate(ctx, pod, id, index, gen, reason, deadlineUnix, 0)
}

func (a *HibernautAgent) callGangCutRequestWithEstimate(
	ctx context.Context,
	pod *corev1.Pod,
	id string,
	index int,
	gen uint64,
	reason string,
	deadlineUnix int64,
	saveEstSec int64,
) (gang.RPCResponse, int, error) {
	req := gang.CutRequest{
		Action:         internalauth.ActionGangCutRequest,
		NodeName:       a.effectiveNodeName(),
		PodNamespace:   pod.Namespace,
		PodName:        pod.Name,
		ExpectedPodUID: string(pod.UID),
		Gang: gang.ActionRef{
			ID:    id,
			Index: index,
			Gen:   gen,
		},
		Reason:       reason,
		DeadlineUnix: deadlineUnix,
		SaveEstSec:   saveEstSec,
	}
	return a.postGangAction(ctx, req.Action, req)
}

func (a *HibernautAgent) callGangReport(ctx context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
	req.Action = internalauth.ActionGangReport
	req.NodeName = a.effectiveNodeName()
	return a.postGangAction(ctx, req.Action, req)
}

func (a *HibernautAgent) postGangAction(ctx context.Context, action string, reqBody any) (gang.RPCResponse, int, error) {
	var out gang.RPCResponse
	if a == nil {
		return out, 0, fmt.Errorf("agent unavailable")
	}
	baseURL := strings.TrimRight(strings.TrimSpace(a.controllerServiceURL), "/")
	if baseURL == "" {
		return out, 0, fmt.Errorf("controllerServiceURL is not configured")
	}
	tokenPath := cmp.Or(strings.TrimSpace(a.saTokenPath), defaultServiceAccountTokenPath)
	rawToken, err := os.ReadFile(tokenPath)
	if err != nil {
		return out, 0, fmt.Errorf("read serviceaccount token %s: %w", tokenPath, err)
	}
	bearer := strings.TrimSpace(string(rawToken))
	if bearer == "" {
		return out, 0, fmt.Errorf("empty serviceaccount token at %s", tokenPath)
	}
	payload, err := json.Marshal(reqBody)
	if err != nil {
		return out, 0, err
	}

	_ = a.refreshInternalAuthMaterial(ctx, false)

	endpoint := baseURL + internalauth.AgentActionPath
	var lastErr error
	lastCode := 0
	for attempt := 0; attempt < 4; attempt++ {
		a.authMu.RLock()
		client := a.customControllerHTTPClient
		if client == nil {
			client = a.controllerHTTPClient
		}
		a.authMu.RUnlock()
		if client == nil {
			client = &http.Client{Timeout: 10 * time.Second}
		}

		reqCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
		httpReq, reqErr := http.NewRequestWithContext(reqCtx, http.MethodPost, endpoint, bytes.NewReader(payload))
		if reqErr != nil {
			cancel()
			return out, 0, reqErr
		}
		httpReq.Header.Set("Content-Type", "application/json")
		httpReq.Header.Set("Authorization", "Bearer "+bearer)

		resp, doErr := client.Do(httpReq)
		if doErr != nil {
			cancel()
			lastErr = doErr
			if ctx.Err() != nil {
				break
			}
			if attempt < 3 {
				_ = a.refreshInternalAuthMaterial(ctx, true)
				sleepWithCtx(ctx, 150*time.Millisecond)
			}
			continue
		}
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 256*1024))
		_ = resp.Body.Close()
		cancel()

		lastCode = resp.StatusCode
		out = gang.RPCResponse{}
		_ = json.Unmarshal(body, &out)
		if resp.StatusCode == http.StatusOK && out.OK {
			return out, resp.StatusCode, nil
		}
		errMsg := cmp.Or(strings.TrimSpace(out.Error), strings.TrimSpace(string(body)), resp.Status)
		lastErr = fmt.Errorf("controller %s returned %d: %s", action, resp.StatusCode, errMsg)
		if resp.StatusCode == http.StatusConflict || resp.StatusCode == http.StatusBadRequest ||
			resp.StatusCode == http.StatusForbidden || resp.StatusCode == http.StatusUnauthorized {
			return out, resp.StatusCode, lastErr
		}
		if attempt < 3 {
			delay := 150 * time.Millisecond
			if out.RetryAfterMs > 0 {
				delay = time.Duration(out.RetryAfterMs) * time.Millisecond
			}
			_ = a.refreshInternalAuthMaterial(ctx, true)
			sleepWithCtx(ctx, delay)
		}
	}
	return out, lastCode, lastErr
}

func sleepWithCtx(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}
