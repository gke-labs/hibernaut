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
	"cmp"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/gke-labs/hibernaut/pkg/internalauth"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

const (
	defaultServiceAccountTokenPath = "/var/run/secrets/kubernetes.io/serviceaccount/token"
	hostRuntimeDefaultSeccompFile  = "/host/proc/1/root/var/lib/kubelet/seccomp/profiles/hibernaut-runtime-default.json"
	minNonCriticalShutdownGrace    = 110 * time.Second

	annManifestHMACSecretRef         = "hibernaut.gke.io/manifest-hmac-secret-ref"
	annManifestHMACSecretName        = "hibernaut.gke.io/manifest-hmac-secret-name"
	annManifestHMACSecretKey         = "hibernaut.gke.io/manifest-hmac-secret-key"
	annManifestHMACPreviousSecretKey = "hibernaut.gke.io/manifest-hmac-previous-key"
)

var (
	authForceRefreshCooldown = 5 * time.Second

	reKubeletFlagGrace     = regexp.MustCompile(`--shutdown-grace-period(?:=|\s+)([^\s"']+)`)
	reKubeletFlagGraceCrit = regexp.MustCompile(`--shutdown-grace-period-critical-pods(?:=|\s+)([^\s"']+)`)

	defaultHostKubeletFallbackPaths = []string{
		"/host/proc/1/root/var/lib/kubelet/config.yaml",
		"/var/lib/kubelet/config.yaml",
		"/host/proc/1/root/etc/default/kubelet",
		"/etc/default/kubelet",
		"/home/kubernetes/kubelet-config.yaml",
	}
	hostKubeletConfigFallbackPaths = defaultHostKubeletFallbackPaths
)

type manifestHMACSecretRefSpec struct {
	Name        string `json:"name"`
	Key         string `json:"key"`
	PreviousKey string `json:"previousKey"`
	Namespace   string `json:"namespace"`
}

type cachedCustomManifestHMAC struct {
	primary   []byte
	previous  []byte
	fetchedAt time.Time
}

type cachedCustomManifestHMACRef struct {
	ref       manifestHMACSecretRefSpec
	hasCustom bool
	fetchedAt time.Time
}

func writeFileAtomicSameDir(dst string, data []byte, perm os.FileMode) error {
	dir := filepath.Dir(dst)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmpFile, err := os.CreateTemp(dir, "."+filepath.Base(dst)+".tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmpFile.Name()
	cleanup := func() {
		_ = tmpFile.Close()
		_ = os.Remove(tmpName)
	}
	if _, err := tmpFile.Write(data); err != nil {
		cleanup()
		return err
	}
	if err := tmpFile.Sync(); err != nil {
		cleanup()
		return err
	}
	if err := tmpFile.Chmod(perm); err != nil {
		cleanup()
		return err
	}
	if err := tmpFile.Close(); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	if err := os.Rename(tmpName, dst); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	return nil
}

func installHostSeccompProfiles(seccompDir string, log logr.Logger) error {
	if err := os.MkdirAll(seccompDir, 0o755); err != nil {
		return err
	}
	profileBytes, err := internalauth.GenerateRuntimeDefaultBlockIOUringProfile()
	if err != nil {
		return fmt.Errorf("generate runtime-default seccomp profile: %w", err)
	}
	targets := []string{
		filepath.Join(seccompDir, internalauth.SeccompProfileFileName),
		filepath.Join(seccompDir, internalauth.CRIUSeccompProfileFileName),
		filepath.Join(seccompDir, internalauth.CompatCRIUSeccompFileName),
		filepath.Join(seccompDir, "block-iouring.json"),
	}
	for _, dst := range targets {
		if err := writeFileAtomicSameDir(dst, profileBytes, 0o644); err != nil {
			return err
		}
	}
	log.Info("Installed hardened RuntimeDefault + CRIU + block-iouring seccomp profiles on node",
		"primary", targets[0], "criuCompat", targets[1], "legacyCompat", targets[2])
	return nil
}

func parseKubeletDurationMatch(raw string, reMatch []string) (time.Duration, bool) {
	if len(reMatch) < 2 {
		return 0, false
	}
	// Extract the value token immediately following the prefix capture group.
	full := strings.TrimSpace(reMatch[0])
	idx := strings.Index(full, ":")
	if idx < 0 {
		return 0, false
	}
	rest := strings.TrimSpace(full[idx+1:])
	if cIdx := strings.Index(rest, "#"); cIdx >= 0 {
		rest = strings.TrimSpace(rest[:cIdx])
	}
	fields := strings.Fields(rest)
	if len(fields) == 0 {
		return 0, false
	}
	val := strings.Trim(fields[0], `"'`)
	d, err := time.ParseDuration(val)
	if err != nil || d < 0 {
		return 0, false
	}
	return d, true
}

func parseKubeletFlagDurationMatch(re *regexp.Regexp, raw string) (time.Duration, bool) {
	m := re.FindStringSubmatch(raw)
	if len(m) < 2 {
		return 0, false
	}
	val := strings.Trim(strings.TrimSpace(m[1]), `"'`)
	d, err := time.ParseDuration(val)
	if err != nil || d < 0 {
		return 0, false
	}
	return d, true
}

func parseKubeletNonCriticalGrace(raw string) (time.Duration, bool) {
	totalMatch := reKubeletShutdownGrace.FindStringSubmatch(raw)
	total, okTotal := parseKubeletDurationMatch(raw, totalMatch)
	if !okTotal {
		total, okTotal = parseKubeletFlagDurationMatch(reKubeletFlagGrace, raw)
	}
	if !okTotal || total <= 0 {
		return 0, false
	}
	critMatch := reKubeletShutdownGraceCrit.FindStringSubmatch(raw)
	crit, okCrit := parseKubeletDurationMatch(raw, critMatch)
	if !okCrit {
		crit, okCrit = parseKubeletFlagDurationMatch(reKubeletFlagGraceCrit, raw)
	}
	if !okCrit {
		crit = 0
	}
	if total <= crit {
		return 0, false
	}
	return total - crit, true
}

func candidateHostKubeletConfigPaths() []string {
	primary := strings.TrimSpace(hostKubeletConfigPath)
	if primary != defaultHostKubeletCfgPath {
		if primary == "" {
			return nil
		}
		return []string{primary}
	}
	paths := make([]string, 0, 1+len(hostKubeletConfigFallbackPaths))
	paths = append(paths, primary)
	for _, p := range hostKubeletConfigFallbackPaths {
		p = strings.TrimSpace(p)
		if p != "" && p != primary {
			paths = append(paths, p)
		}
	}
	return paths
}

func readHostKubeletNonCriticalGrace() (time.Duration, bool) {
	for _, p := range candidateHostKubeletConfigPaths() {
		raw, err := os.ReadFile(p)
		if err != nil {
			continue
		}
		if d, ok := parseKubeletNonCriticalGrace(string(raw)); ok {
			return d, true
		}
	}
	return 0, false
}

func hasSufficientKubeletShutdownGrace(raw string) bool {
	totalMatch := reKubeletShutdownGrace.FindStringSubmatch(raw)
	critMatch := reKubeletShutdownGraceCrit.FindStringSubmatch(raw)
	total, okTotal := parseKubeletDurationMatch(raw, totalMatch)
	crit, okCrit := parseKubeletDurationMatch(raw, critMatch)
	if !okTotal || !okCrit || total <= crit {
		return false
	}
	return (total - crit) >= minNonCriticalShutdownGrace
}

func (a *HibernautAgent) refreshInternalAuthMaterial(ctx context.Context, force bool) error {
	if a == nil || a.clientset == nil {
		return nil
	}
	a.authMu.RLock()
	loadedAt := a.authLoadedAt
	hasPrestop := len(a.prestopHMACKey) > 0
	a.authMu.RUnlock()

	if !loadedAt.IsZero() {
		age := time.Since(loadedAt)
		if !force && hasPrestop && age < 30*time.Second {
			return nil
		}
		// Enforce a 5s minimum cooldown on force=true live Secret Get calls so
		// invalid /prestop token floods cannot DoS kube-apiserver.
		if force && authForceRefreshCooldown > 0 && age < authForceRefreshCooldown {
			return nil
		}
	}

	ns := cmp.Or(strings.TrimSpace(a.podNamespace), "hibernaut-system")
	sec, err := a.clientset.CoreV1().Secrets(ns).Get(ctx, internalauth.InternalAuthSecretName, metav1.GetOptions{})
	if err != nil {
		return err
	}

	prestopKey := bytes.Clone(bytes.TrimSpace(sec.Data[internalauth.SecretKeyPrestopHMAC]))
	prevPrestopKey := bytes.Clone(bytes.TrimSpace(sec.Data[internalauth.SecretKeyPreviousPrestopHMAC]))
	manifestKey := bytes.Clone(bytes.TrimSpace(sec.Data[internalauth.SecretKeyManifestHMAC]))
	prevManifestKey := bytes.Clone(bytes.TrimSpace(sec.Data[internalauth.SecretKeyPreviousManifestHMAC]))

	if customSecName := strings.TrimSpace(os.Getenv("HIBERNAUT_MANIFEST_HMAC_SECRET_NAME")); customSecName != "" {
		customKeyName := cmp.Or(strings.TrimSpace(os.Getenv("HIBERNAUT_MANIFEST_HMAC_SECRET_KEY")), internalauth.SecretKeyManifestHMAC)
		customPrevKeyName := cmp.Or(strings.TrimSpace(os.Getenv("HIBERNAUT_MANIFEST_HMAC_PREVIOUS_KEY")), internalauth.SecretKeyPreviousManifestHMAC)
		if customSecName == internalauth.InternalAuthSecretName {
			if v := bytes.TrimSpace(sec.Data[customKeyName]); len(v) > 0 {
				manifestKey = bytes.Clone(v)
			}
			prevManifestKey = bytes.Clone(bytes.TrimSpace(sec.Data[customPrevKeyName]))
		} else {
			customSec, cErr := a.clientset.CoreV1().Secrets(ns).Get(ctx, customSecName, metav1.GetOptions{})
			if cErr != nil {
				if !apierrors.IsNotFound(cErr) {
					// Transient/API failure on custom Secret: keep existing loaded keys untouched.
					return cErr
				}
				manifestKey = nil
				prevManifestKey = nil
			} else if customSec != nil {
				manifestKey = bytes.Clone(bytes.TrimSpace(customSec.Data[customKeyName]))
				prevManifestKey = bytes.Clone(bytes.TrimSpace(customSec.Data[customPrevKeyName]))
			}
		}
	}

	// Only fall back to static HIBERNAUT_MANIFEST_HMAC_KEY env vars when live Secret
	// material is absent so rotated Secrets or custom manifestHmacSecretRef are never overridden,
	// and never resurrect HIBERNAUT_PREVIOUS_MANIFEST_HMAC_KEY when a Secret has a primary key
	// and an intentionally empty previousKey.
	if len(manifestKey) == 0 {
		if envKey := strings.TrimSpace(os.Getenv("HIBERNAUT_MANIFEST_HMAC_KEY")); envKey != "" {
			manifestKey = []byte(envKey)
			if len(prevManifestKey) == 0 {
				if envPrevKey := strings.TrimSpace(os.Getenv("HIBERNAUT_PREVIOUS_MANIFEST_HMAC_KEY")); envPrevKey != "" {
					prevManifestKey = []byte(envPrevKey)
				}
			}
		}
	}
	caPEM := bytes.Clone(sec.Data[internalauth.SecretKeyCACert])

	reqSigned := parseBoolOption(nil, "", "HIBERNAUT_REQUIRE_MANIFEST_HMAC",
		parseBoolOption(nil, "", "GCS_REQUIRE_SIGNED_MANIFESTS", true))

	a.authMu.RLock()
	needTransportRebuild := a.customControllerHTTPClient == nil && (a.controllerHTTPClient == nil || !bytes.Equal(a.controllerCABundle, caPEM))
	a.authMu.RUnlock()

	var newClient *http.Client
	var newTransport *http.Transport
	if needTransportRebuild {
		var pool *x509.CertPool
		if len(caPEM) > 0 {
			// Pin strictly to the controller's CA PEM bundle when present.
			pinned := x509.NewCertPool()
			if pinned.AppendCertsFromPEM(caPEM) {
				pool = pinned
			}
		}
		if pool == nil {
			sysPool, poolErr := x509.SystemCertPool()
			if poolErr != nil || sysPool == nil {
				sysPool = x509.NewCertPool()
			}
			if len(caPEM) > 0 {
				sysPool.AppendCertsFromPEM(caPEM)
			}
			pool = sysPool
		}
		newTransport = &http.Transport{
			TLSClientConfig: &tls.Config{
				MinVersion:         tls.VersionTLS12,
				InsecureSkipVerify: false,
				RootCAs:            pool,
			},
		}
		newClient = &http.Client{
			Timeout:   10 * time.Second,
			Transport: newTransport,
		}
	}

	var oldTransport *http.Transport
	a.authMu.Lock()
	a.prestopHMACKey = prestopKey
	a.previousPrestopHMACKey = prevPrestopKey
	a.manifestHMACKey = manifestKey
	a.previousManifestHMACKey = prevManifestKey
	a.requireManifestHMAC = reqSigned
	if a.customControllerHTTPClient == nil && newClient != nil {
		if a.controllerHTTPClient == nil || !bytes.Equal(a.controllerCABundle, caPEM) {
			oldTransport = a.controllerTransport
			a.controllerTransport = newTransport
			a.controllerHTTPClient = newClient
			a.controllerCABundle = bytes.Clone(caPEM)
		}
	}
	a.authLoadedAt = time.Now()
	a.authMu.Unlock()

	// Close idle keep-alive sockets on the retired Transport after CA bundle rotation.
	if oldTransport != nil && oldTransport != newTransport {
		oldTransport.CloseIdleConnections()
	}
	return nil
}

func (a *HibernautAgent) waitInitialAuthMaterial(ctx context.Context, maxWait time.Duration) {
	deadline := time.Now().Add(maxWait)
	for {
		if err := a.refreshInternalAuthMaterial(ctx, true); err == nil {
			a.log.Info("Loaded shared internal auth material",
				"secret", internalauth.InternalAuthSecretName,
				"namespace", cmp.Or(a.podNamespace, "hibernaut-system"))
			return
		}
		if time.Now().After(deadline) || ctx.Err() != nil {
			a.log.Info("Proceeding before hibernaut-internal-auth is available; will retry lazily",
				"secret", internalauth.InternalAuthSecretName)
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(500 * time.Millisecond):
		}
	}
}

func (a *HibernautAgent) getPrestopHMACKeys(ctx context.Context, forceRefresh bool) ([]byte, []byte) {
	if forceRefresh {
		_ = a.refreshInternalAuthMaterial(ctx, true)
	} else {
		a.authMu.RLock()
		hasKey := len(a.prestopHMACKey) > 0
		a.authMu.RUnlock()
		if !hasKey {
			_ = a.refreshInternalAuthMaterial(ctx, false)
		}
	}
	a.authMu.RLock()
	defer a.authMu.RUnlock()
	return bytes.Clone(a.prestopHMACKey), bytes.Clone(a.previousPrestopHMACKey)
}

func (a *HibernautAgent) getPrestopHMACKey(ctx context.Context, forceRefresh bool) []byte {
	primary, _ := a.getPrestopHMACKeys(ctx, forceRefresh)
	return primary
}

func parseCustomManifestHMACSecretRefFromPod(pod *corev1.Pod) (manifestHMACSecretRefSpec, bool) {
	if pod == nil || len(pod.Annotations) == 0 {
		return manifestHMACSecretRefSpec{}, false
	}
	if rawRef := strings.TrimSpace(pod.Annotations[annManifestHMACSecretRef]); rawRef != "" {
		if strings.HasPrefix(rawRef, "{") {
			var parsed manifestHMACSecretRefSpec
			if err := json.Unmarshal([]byte(rawRef), &parsed); err == nil && strings.TrimSpace(parsed.Name) != "" {
				parsed.Name = strings.TrimSpace(parsed.Name)
				parsed.Key = cmp.Or(strings.TrimSpace(parsed.Key), internalauth.SecretKeyManifestHMAC)
				parsed.PreviousKey = cmp.Or(strings.TrimSpace(parsed.PreviousKey), internalauth.SecretKeyPreviousManifestHMAC)
				return parsed, true
			}
		}
		name, key, hasSep := strings.Cut(rawRef, ":")
		if !hasSep {
			name, key, _ = strings.Cut(rawRef, "/")
		}
		name = strings.TrimSpace(name)
		if name != "" {
			return manifestHMACSecretRefSpec{
				Name:        name,
				Key:         cmp.Or(strings.TrimSpace(key), strings.TrimSpace(pod.Annotations[annManifestHMACSecretKey]), internalauth.SecretKeyManifestHMAC),
				PreviousKey: cmp.Or(strings.TrimSpace(pod.Annotations[annManifestHMACPreviousSecretKey]), internalauth.SecretKeyPreviousManifestHMAC),
			}, true
		}
	}
	if secName := strings.TrimSpace(pod.Annotations[annManifestHMACSecretName]); secName != "" {
		return manifestHMACSecretRefSpec{
			Name:        secName,
			Key:         cmp.Or(strings.TrimSpace(pod.Annotations[annManifestHMACSecretKey]), internalauth.SecretKeyManifestHMAC),
			PreviousKey: cmp.Or(strings.TrimSpace(pod.Annotations[annManifestHMACPreviousSecretKey]), internalauth.SecretKeyPreviousManifestHMAC),
		}, true
	}
	return manifestHMACSecretRefSpec{}, false
}

func (a *HibernautAgent) resolvePodOrCRCustomManifestHMACRef(ctx context.Context, pod *corev1.Pod) (manifestHMACSecretRefSpec, bool, error) {
	if ref, ok := parseCustomManifestHMACSecretRefFromPod(pod); ok {
		return ref, true, nil
	}
	if a == nil || pod == nil {
		return manifestHMACSecretRefSpec{}, false, nil
	}
	target, ok := resolvePodMigrationTarget(pod)
	if !ok || strings.TrimSpace(target.HibernautName) == "" {
		return manifestHMACSecretRefSpec{}, false, nil
	}
	crCacheKey := strings.TrimSpace(pod.Namespace) + "/" + strings.TrimSpace(target.HibernautName)
	var sm *unstructured.Unstructured
	if a.hibernautLister != nil {
		if obj, err := a.hibernautLister.ByNamespace(pod.Namespace).Get(target.HibernautName); err == nil {
			if u, uOK := obj.(*unstructured.Unstructured); uOK {
				sm = u
			}
		}
	}
	if sm == nil && a.dynClient != nil {
		baseCtx := ctx
		if baseCtx == nil {
			baseCtx = context.Background()
		}
		timeout := customManifestHMACLookupTimeout
		if timeout <= 0 {
			timeout = 2 * time.Second
		}
		crCtx, cancel := context.WithTimeout(baseCtx, timeout)
		fetchedSM, getErr := a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).Get(crCtx, target.HibernautName, metav1.GetOptions{})
		cancel()
		if getErr != nil {
			if apierrors.IsNotFound(getErr) {
				a.authMu.Lock()
				delete(a.customManifestHMACCRRefCache, crCacheKey)
				a.authMu.Unlock()
				return manifestHMACSecretRefSpec{}, false, nil
			}
			if apierrors.IsForbidden(getErr) {
				a.authMu.Lock()
				delete(a.customManifestHMACCRRefCache, crCacheKey)
				a.authMu.Unlock()
			}
			return manifestHMACSecretRefSpec{}, false, getErr
		}
		sm = fetchedSM
	}
	if sm == nil {
		return manifestHMACSecretRefSpec{}, false, nil
	}
	refMap, found, _ := unstructured.NestedMap(sm.Object, "spec", "manifestHmacSecretRef")
	if !found || len(refMap) == 0 {
		a.authMu.Lock()
		delete(a.customManifestHMACCRRefCache, crCacheKey)
		a.authMu.Unlock()
		return manifestHMACSecretRefSpec{}, false, nil
	}
	name, _ := refMap["name"].(string)
	name = strings.TrimSpace(name)
	if name == "" {
		a.authMu.Lock()
		delete(a.customManifestHMACCRRefCache, crCacheKey)
		a.authMu.Unlock()
		return manifestHMACSecretRefSpec{}, false, nil
	}
	key, _ := refMap["key"].(string)
	prevKey, _ := refMap["previousKey"].(string)
	ns, _ := refMap["namespace"].(string)
	resolved := manifestHMACSecretRefSpec{
		Name:        name,
		Key:         cmp.Or(strings.TrimSpace(key), internalauth.SecretKeyManifestHMAC),
		PreviousKey: cmp.Or(strings.TrimSpace(prevKey), internalauth.SecretKeyPreviousManifestHMAC),
		Namespace:   strings.TrimSpace(ns),
	}
	a.authMu.Lock()
	if a.customManifestHMACCRRefCache == nil {
		a.customManifestHMACCRRefCache = make(map[string]cachedCustomManifestHMACRef)
	}
	if len(a.customManifestHMACCRRefCache) > 64 {
		clear(a.customManifestHMACCRRefCache)
	}
	a.customManifestHMACCRRefCache[crCacheKey] = cachedCustomManifestHMACRef{
		ref:       resolved,
		hasCustom: true,
		fetchedAt: time.Now(),
	}
	a.authMu.Unlock()
	return resolved, true, nil
}

var (
	customManifestHMACLookupTimeout = 2 * time.Second
	customManifestHMACMaxStaleAge   = 5 * time.Minute
)

func isForbiddenCustomManifestHMACSecretName(name string) bool {
	trimmed := strings.TrimSpace(name)
	if trimmed == "" {
		return true
	}
	return strings.EqualFold(trimmed, internalauth.InternalAuthSecretName) ||
		strings.EqualFold(trimmed, internalauth.WebhookTLSSecretName)
}

func customManifestHMACCandidateNamespaces(podNS, agentNS, refNS string) []string {
	podNS = strings.TrimSpace(podNS)
	agentNS = strings.TrimSpace(agentNS)
	refNS = strings.TrimSpace(refNS)
	if podNS == "" || podNS == agentNS || strings.EqualFold(podNS, "hibernaut-system") {
		return nil
	}
	if refNS != "" {
		if refNS != podNS {
			return nil
		}
		return []string{podNS}
	}
	return []string{podNS}
}

func customManifestHMACCacheKey(candidateNamespaces []string, ref manifestHMACSecretRefSpec) string {
	return strings.Join(candidateNamespaces, ",") + "|" + ref.Name + "|" + ref.Key + "|" + ref.PreviousKey
}

func (a *HibernautAgent) serveWarmCustomManifestHMACCache(cacheKey string, maxAge time.Duration) ([]byte, []byte, bool) {
	if a == nil || maxAge <= 0 {
		return nil, nil, false
	}
	a.authMu.RLock()
	defer a.authMu.RUnlock()
	if a.customManifestHMACCache == nil {
		return nil, nil, false
	}
	entry, ok := a.customManifestHMACCache[cacheKey]
	if !ok || time.Since(entry.fetchedAt) > maxAge {
		return nil, nil, false
	}
	if len(entry.primary) == 0 && len(entry.previous) == 0 {
		return nil, nil, false
	}
	return bytes.Clone(entry.primary), bytes.Clone(entry.previous), true
}

func (a *HibernautAgent) resolveCustomManifestHMACKeys(ctx context.Context, pod *corev1.Pod, ref manifestHMACSecretRefSpec, reqSigned bool) ([]byte, []byte, bool) {
	if a == nil || a.clientset == nil || pod == nil {
		return nil, nil, reqSigned
	}
	if isForbiddenCustomManifestHMACSecretName(ref.Name) {
		return nil, nil, reqSigned
	}
	baseCtx := ctx
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	timeout := customManifestHMACLookupTimeout
	if timeout <= 0 {
		timeout = 2 * time.Second
	}
	allowedNS := strings.TrimSpace(pod.Namespace)
	agentNS := cmp.Or(strings.TrimSpace(a.podNamespace), "hibernaut-system")
	// Restrict custom workload HMAC Secret lookup strictly to the pod's own
	// namespace (never agentNS / hibernaut-system) and reject hibernaut-internal-auth.
	candidateNamespaces := customManifestHMACCandidateNamespaces(allowedNS, agentNS, ref.Namespace)
	if len(candidateNamespaces) == 0 {
		return nil, nil, reqSigned
	}
	cacheKey := customManifestHMACCacheKey(candidateNamespaces, ref)
	cooldown := authForceRefreshCooldown
	if cooldown <= 0 {
		cooldown = time.Second
	}
	if p, prev, freshOK := a.serveWarmCustomManifestHMACCache(cacheKey, cooldown); freshOK {
		return p, prev, reqSigned
	}

	sawTransientErr := false
	sawForbidden := false
	for _, secNS := range candidateNamespaces {
		secCtx, cancelSec := context.WithTimeout(baseCtx, timeout)
		sec, sErr := a.clientset.CoreV1().Secrets(secNS).Get(secCtx, ref.Name, metav1.GetOptions{})
		cancelSec()
		if sErr != nil {
			if apierrors.IsForbidden(sErr) {
				sawForbidden = true
			} else if !apierrors.IsNotFound(sErr) {
				sawTransientErr = true
			}
			continue
		}
		if sec == nil {
			continue
		}
		primary := bytes.Clone(bytes.TrimSpace(sec.Data[ref.Key]))
		prev := bytes.Clone(bytes.TrimSpace(sec.Data[ref.PreviousKey]))
		if len(primary) > 0 || len(prev) > 0 {
			a.authMu.Lock()
			if a.customManifestHMACCache == nil {
				a.customManifestHMACCache = make(map[string]cachedCustomManifestHMAC)
			}
			if len(a.customManifestHMACCache) > 64 {
				clear(a.customManifestHMACCache)
			}
			a.customManifestHMACCache[cacheKey] = cachedCustomManifestHMAC{
				primary:   bytes.Clone(primary),
				previous:  bytes.Clone(prev),
				fetchedAt: time.Now(),
			}
			a.authMu.Unlock()
			return primary, prev, reqSigned
		}
	}
	if sawTransientErr && !sawForbidden {
		if p, prev, warmOK := a.serveWarmCustomManifestHMACCache(cacheKey, customManifestHMACMaxStaleAge); warmOK {
			return p, prev, reqSigned
		}
	} else {
		a.authMu.Lock()
		delete(a.customManifestHMACCache, cacheKey)
		a.authMu.Unlock()
	}
	// Fail closed on missing/unreadable custom manifestHmacSecretRef rather than
	// silently falling back to static HIBERNAUT_MANIFEST_HMAC_KEY!
	return nil, nil, reqSigned
}

func (a *HibernautAgent) getManifestHMACKeysConfigForPod(ctx context.Context, pod *corev1.Pod) ([]byte, []byte, bool) {
	if a != nil && a.clientset != nil && pod != nil {
		baseCtx := ctx
		if baseCtx == nil {
			baseCtx = context.Background()
		}
		allowedNS := strings.TrimSpace(pod.Namespace)
		agentNS := cmp.Or(strings.TrimSpace(a.podNamespace), "hibernaut-system")

		ref, hasCustom, refErr := a.resolvePodOrCRCustomManifestHMACRef(baseCtx, pod)
		if refErr != nil {
			reqSigned := a.isManifestHMACRequired()
			if !apierrors.IsNotFound(refErr) && !apierrors.IsForbidden(refErr) {
				if target, ok := resolvePodMigrationTarget(pod); ok && strings.TrimSpace(target.HibernautName) != "" {
					crCacheKey := allowedNS + "/" + strings.TrimSpace(target.HibernautName)
					a.authMu.RLock()
					cachedRef, hasCachedRef := a.customManifestHMACCRRefCache[crCacheKey]
					a.authMu.RUnlock()
					if hasCachedRef && cachedRef.hasCustom &&
						!isForbiddenCustomManifestHMACSecretName(cachedRef.ref.Name) &&
						time.Since(cachedRef.fetchedAt) <= customManifestHMACMaxStaleAge {
						cands := customManifestHMACCandidateNamespaces(allowedNS, agentNS, cachedRef.ref.Namespace)
						if len(cands) > 0 {
							ck := customManifestHMACCacheKey(cands, cachedRef.ref)
							if p, prev, warmOK := a.serveWarmCustomManifestHMACCache(ck, customManifestHMACMaxStaleAge); warmOK {
								return p, prev, reqSigned
							}
						}
					}
				}
			}
			// Never silently fall back to the static cluster HMAC key on CR lookup failure.
			return nil, nil, reqSigned
		}
		if hasCustom {
			reqSigned := a.isManifestHMACRequired()
			return a.resolveCustomManifestHMACKeys(baseCtx, pod, ref, reqSigned)
		}
	}
	return a.getManifestHMACKeysConfig()
}

func (a *HibernautAgent) isManifestHMACRequired() bool {
	if a != nil {
		a.authMu.RLock()
		req := a.requireManifestHMAC
		loaded := !a.authLoadedAt.IsZero()
		a.authMu.RUnlock()
		if req {
			return true
		}
		if loaded {
			return false
		}
	}
	return parseBoolOption(nil, "", "HIBERNAUT_REQUIRE_MANIFEST_HMAC",
		parseBoolOption(nil, "", "GCS_REQUIRE_SIGNED_MANIFESTS", true))
}

func (a *HibernautAgent) getManifestHMACKeysConfig() ([]byte, []byte, bool) {
	a.authMu.RLock()
	hasKey := len(a.manifestHMACKey) > 0
	a.authMu.RUnlock()
	if !hasKey && a.clientset != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = a.refreshInternalAuthMaterial(ctx, false)
		cancel()
	}
	a.authMu.RLock()
	key := bytes.Clone(a.manifestHMACKey)
	prevKey := bytes.Clone(a.previousManifestHMACKey)
	req := a.requireManifestHMAC
	loaded := !a.authLoadedAt.IsZero()
	a.authMu.RUnlock()
	if len(key) == 0 {
		if envKey := strings.TrimSpace(os.Getenv("HIBERNAUT_MANIFEST_HMAC_KEY")); envKey != "" {
			key = []byte(envKey)
			if len(prevKey) == 0 {
				if envPrev := strings.TrimSpace(os.Getenv("HIBERNAUT_PREVIOUS_MANIFEST_HMAC_KEY")); envPrev != "" {
					prevKey = []byte(envPrev)
				}
			}
		}
	}
	if !req && !loaded {
		req = parseBoolOption(nil, "", "HIBERNAUT_REQUIRE_MANIFEST_HMAC",
			parseBoolOption(nil, "", "GCS_REQUIRE_SIGNED_MANIFESTS", true))
	}
	return key, prevKey, req
}

func resolveAgentMetricsAddr(metricsAddrEnv, bindAllEnv string) string {
	if addr := strings.TrimSpace(metricsAddrEnv); addr != "" {
		return addr
	}
	if v, ok := parseBoolString(bindAllEnv); ok && v {
		return ":2113"
	}
	return "127.0.0.1:2113"
}

func isLoopbackRemoteAddr(remoteAddr string) bool {
	remoteAddr = strings.TrimSpace(remoteAddr)
	if remoteAddr == "" {
		return true
	}
	host, _, err := net.SplitHostPort(remoteAddr)
	if err != nil {
		host = remoteAddr
	}
	ip := net.ParseIP(strings.Trim(host, "[]"))
	if ip == nil {
		return host == "localhost"
	}
	return ip.IsLoopback()
}

func isPlausibleHexHMAC(tok string) bool {
	if len(tok) != 64 {
		return false
	}
	_, err := hex.DecodeString(tok)
	return err == nil
}

func (a *HibernautAgent) verifyPodPrestopAuth(ctx context.Context, pod *corev1.Pod, smHint, gotToken string, allowLegacyUnannotated bool) bool {
	if pod == nil {
		return false
	}
	authMode := strings.TrimSpace(pod.Annotations[internalauth.AnnPrestopAuth])
	nonce := strings.TrimSpace(pod.Annotations[internalauth.AnnPrestopNonce])
	smName := strings.TrimSpace(smHint)
	if t, ok := resolvePodMigrationTarget(pod); ok && t.HibernautName != "" {
		smName = t.HibernautName
	}

	if authMode == internalauth.PrestopAuthHMACV1 || nonce != "" {
		key, prevKey := a.getPrestopHMACKeys(ctx, false)
		if (len(key) > 0 && internalauth.VerifyPrestopToken(key, pod.Namespace, smName, nonce, gotToken)) ||
			(len(prevKey) > 0 && internalauth.VerifyPrestopToken(prevKey, pod.Namespace, smName, nonce, gotToken)) {
			return true
		}
		// Refresh at most once per cooldown window in case the shared internal auth secret was rotated after startup.
		key, prevKey = a.getPrestopHMACKeys(ctx, true)
		return (len(key) > 0 && internalauth.VerifyPrestopToken(key, pod.Namespace, smName, nonce, gotToken)) ||
			(len(prevKey) > 0 && internalauth.VerifyPrestopToken(prevKey, pod.Namespace, smName, nonce, gotToken))
	}

	// rolling upgrade continuity: allow pre-v0.0.10 unannotated running pods ONLY
	// when the node is actively preempting or the pod already has DeletionTimestamp set.
	return allowLegacyUnannotated
}

func (a *HibernautAgent) useControllerProxy() bool {
	return a != nil && strings.TrimSpace(a.controllerServiceURL) != ""
}

func (a *HibernautAgent) callControllerAgentAction(ctx context.Context, req internalauth.AgentActionRequest) (internalauth.AgentActionResponse, error) {
	var out internalauth.AgentActionResponse
	baseURL := strings.TrimRight(strings.TrimSpace(a.controllerServiceURL), "/")
	if baseURL == "" {
		return out, fmt.Errorf("controllerServiceURL is not configured")
	}
	req.NodeName = a.effectiveNodeName()

	tokenPath := cmp.Or(strings.TrimSpace(a.saTokenPath), defaultServiceAccountTokenPath)
	rawToken, err := os.ReadFile(tokenPath)
	if err != nil {
		return out, fmt.Errorf("read serviceaccount token %s: %w", tokenPath, err)
	}
	bearer := strings.TrimSpace(string(rawToken))
	if bearer == "" {
		return out, fmt.Errorf("empty serviceaccount token at %s", tokenPath)
	}

	payload, err := json.Marshal(req)
	if err != nil {
		return out, err
	}

	_ = a.refreshInternalAuthMaterial(ctx, false)
	a.authMu.RLock()
	client := a.customControllerHTTPClient
	if client == nil {
		client = a.controllerHTTPClient
	}
	a.authMu.RUnlock()
	if client == nil {
		client = &http.Client{Timeout: 10 * time.Second}
	}

	endpoint := baseURL + internalauth.AgentActionPath
	var lastErr error
	for attempt := 0; attempt < 3; attempt++ {
		reqCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
		httpReq, reqErr := http.NewRequestWithContext(reqCtx, http.MethodPost, endpoint, bytes.NewReader(payload))
		if reqErr != nil {
			cancel()
			return out, reqErr
		}
		httpReq.Header.Set("Content-Type", "application/json")
		httpReq.Header.Set("Authorization", "Bearer "+bearer)

		resp, doErr := client.Do(httpReq)
		if doErr != nil {
			cancel()
			lastErr = doErr
			if attempt < 2 {
				_ = a.refreshInternalAuthMaterial(ctx, true)
				time.Sleep(150 * time.Millisecond)
			}
			continue
		}
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 64*1024))
		_ = resp.Body.Close()
		cancel()

		_ = json.Unmarshal(body, &out)
		if resp.StatusCode == http.StatusOK && out.OK {
			return out, nil
		}
		errMsg := cmp.Or(strings.TrimSpace(out.Error), strings.TrimSpace(string(body)), resp.Status)
		lastErr = fmt.Errorf("controller agent-action %s returned %d: %s", req.Action, resp.StatusCode, errMsg)
		if resp.StatusCode == http.StatusBadRequest || resp.StatusCode == http.StatusForbidden || resp.StatusCode == http.StatusUnauthorized {
			return out, &permanentControllerActionError{
				statusCode: resp.StatusCode,
				denyReason: strings.TrimSpace(resp.Header.Get("X-Hibernaut-Deny-Reason")),
				err:        lastErr,
			}
		}
		if attempt < 2 {
			_ = a.refreshInternalAuthMaterial(ctx, true)
			time.Sleep(150 * time.Millisecond)
		}
	}
	return out, lastErr
}

func (a *HibernautAgent) markPodColdRestarted(ctx context.Context, pod *corev1.Pod, reason string) bool {
	if pod == nil {
		return false
	}
	clearInMem := func() {
		if uid := string(pod.UID); uid != "" {
			a.mu.Lock()
			delete(a.restoredContainers, uid)
			delete(a.restoredSnapshotID, uid)
			delete(a.restoreDoneInFlight, uid)
			a.mu.Unlock()
		}
	}
	if a.useControllerProxy() {
		if _, err := a.callControllerAgentAction(ctx, internalauth.AgentActionRequest{
			Action:         internalauth.ActionMarkPodColdRestarted,
			PodNamespace:   pod.Namespace,
			PodName:        pod.Name,
			ExpectedPodUID: string(pod.UID),
			Reason:         reason,
		}); err != nil {
			a.log.Error(err, "Controller proxy markPodColdRestarted failed", "pod", pod.Name)
			return false
		}
		clearInMem()
		return true
	}
	if a.clientset == nil {
		clearInMem()
		return true
	}
	for attempt := 0; attempt < 3; attempt++ {
		pCopy, gErr := a.clientset.CoreV1().Pods(pod.Namespace).Get(ctx, pod.Name, metav1.GetOptions{})
		if gErr != nil {
			return false
		}
		if pod.UID != "" && pCopy.UID != "" && pCopy.UID != pod.UID {
			return false
		}
		if pCopy.Annotations == nil {
			pCopy.Annotations = map[string]string{}
		}
		delete(pCopy.Annotations, annRestoreFrom)
		delete(pCopy.Annotations, annRestoreDone)
		delete(pCopy.Annotations, workload.AnnotationRestoredAt)
		delete(pCopy.Annotations, workload.AnnotationRestoredContainer)
		pCopy.Annotations["hibernaut.gke.io/cold-restarted"] = "true"
		pCopy.Annotations["hibernaut.gke.io/cold-restart-reason"] = reason
		if _, uErr := a.clientset.CoreV1().Pods(pod.Namespace).Update(ctx, pCopy, metav1.UpdateOptions{}); uErr == nil {
			clearInMem()
			return true
		}
		time.Sleep(50 * time.Millisecond)
	}
	return false
}

// claimRestoreTargetWithRetry invokes ActionClaimRestoreTarget on the controller with a bounded
// ~2s retry budget so holder-less Hibernaut CRs (Pending, Migrating, Suspended) authorize this
// node's status writes under the tightened ValidatingAdmissionPolicy without letting an
// unestablished or stale pod fail-open. Permanent 400/401/403 rejections return immediately.
func (a *HibernautAgent) claimRestoreTargetWithRetry(ctx context.Context, pod *corev1.Pod, hibernautName string) error {
	if !a.useControllerProxy() || pod == nil {
		return nil
	}
	smName := strings.TrimSpace(hibernautName)
	if smName == "" {
		if target, ok := resolvePodMigrationTarget(pod); ok {
			smName = strings.TrimSpace(target.HibernautName)
		}
	}
	if smName == "" {
		return nil
	}
	claimCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()

	var lastErr error
	for attempt := 0; attempt < 4; attempt++ {
		if attempt > 0 {
			if sleepAgentWithContext(claimCtx, 150*time.Millisecond) != nil {
				break
			}
		}
		resp, err := a.callControllerAgentAction(claimCtx, internalauth.AgentActionRequest{
			Action:         internalauth.ActionClaimRestoreTarget,
			PodNamespace:   pod.Namespace,
			PodName:        pod.Name,
			ExpectedPodUID: string(pod.UID),
			HibernautName:  smName,
		})
		if err == nil {
			if resp.Skipped {
				return &permanentControllerActionError{
					statusCode: http.StatusForbidden,
					err:        fmt.Errorf("claimRestoreTarget skipped for pod %s/%s (%s) on Hibernaut %s", pod.Namespace, pod.Name, pod.UID, smName),
				}
			}
			return nil
		}
		if isPermanentControllerActionError(err) {
			return err
		}
		lastErr = err
		if claimCtx.Err() != nil {
			break
		}
	}
	return lastErr
}

func (a *HibernautAgent) claimRestoreTargetNode(ctx context.Context, pod *corev1.Pod) {
	if err := a.claimRestoreTargetWithRetry(ctx, pod, ""); err != nil {
		a.log.V(1).Info("Controller proxy claimRestoreTargetNode returned error (reconciler/VAP fallback will handle)",
			"pod", pod.Name, "error", err)
	}
}

func (a *HibernautAgent) clearHibernautTriggerAnnotations(ctx context.Context, namespace, hibernautName string, keys ...string) bool {
	return a.clearHibernautTriggerAnnotationsForPod(ctx, nil, namespace, hibernautName, keys...)
}

func (a *HibernautAgent) clearHibernautTriggerAnnotationsForPod(ctx context.Context, pod *corev1.Pod, namespace, hibernautName string, keys ...string) bool {
	if strings.TrimSpace(hibernautName) == "" || len(keys) == 0 {
		return false
	}
	if a.useControllerProxy() {
		req := internalauth.AgentActionRequest{
			Action:         internalauth.ActionClearHibernautAnnotations,
			PodNamespace:   namespace,
			HibernautName:  hibernautName,
			AnnotationKeys: keys,
		}
		if pod != nil {
			if req.PodNamespace == "" {
				req.PodNamespace = pod.Namespace
			}
			req.PodName = pod.Name
			req.ExpectedPodUID = string(pod.UID)
		}
		if _, err := a.callControllerAgentAction(ctx, req); err != nil {
			a.log.Error(err, "Controller proxy clearHibernautTriggerAnnotations failed", "hibernaut", hibernautName, "keys", keys)
			return false
		}
		return true
	}
	if a.dynClient == nil {
		return false
	}
	sm, err := a.dynClient.Resource(hibernautGVR).Namespace(namespace).Get(ctx, hibernautName, metav1.GetOptions{})
	if err != nil {
		return false
	}
	anns := sm.GetAnnotations()
	changed := false
	for _, k := range keys {
		if anns != nil && anns[k] != "" {
			delete(anns, k)
			changed = true
		}
	}
	if !changed {
		return true
	}
	sm.SetAnnotations(anns)
	_, err = a.dynClient.Resource(hibernautGVR).Namespace(namespace).Update(ctx, sm, metav1.UpdateOptions{})
	return err == nil
}

type permanentControllerActionError struct {
	statusCode int
	denyReason string
	err        error
}

func (e *permanentControllerActionError) Error() string {
	if e == nil || e.err == nil {
		return ""
	}
	return e.err.Error()
}

func (e *permanentControllerActionError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.err
}

func isPermanentControllerActionError(err error) bool {
	var target *permanentControllerActionError
	return errors.As(err, &target)
}

func (a *HibernautAgent) callControllerRestoreSlotAction(ctx context.Context, req workload.RestoreSlotRequest) (workload.RestoreSlotResponse, error) {
	var out workload.RestoreSlotResponse
	baseURL := strings.TrimRight(strings.TrimSpace(a.controllerServiceURL), "/")
	if baseURL == "" {
		return out, fmt.Errorf("controllerServiceURL is not configured")
	}
	req.NodeName = a.effectiveNodeName()

	tokenPath := cmp.Or(strings.TrimSpace(a.saTokenPath), defaultServiceAccountTokenPath)
	rawToken, err := os.ReadFile(tokenPath)
	if err != nil {
		return out, &permanentControllerActionError{err: fmt.Errorf("read serviceaccount token %s: %w", tokenPath, err)}
	}
	bearer := strings.TrimSpace(string(rawToken))
	if bearer == "" {
		return out, &permanentControllerActionError{err: fmt.Errorf("empty serviceaccount token at %s", tokenPath)}
	}

	payload, err := json.Marshal(req)
	if err != nil {
		return out, &permanentControllerActionError{err: err}
	}

	_ = a.refreshInternalAuthMaterial(ctx, false)
	a.authMu.RLock()
	client := a.customControllerHTTPClient
	if client == nil {
		client = a.controllerHTTPClient
	}
	a.authMu.RUnlock()
	if client == nil {
		client = &http.Client{Timeout: 10 * time.Second}
	}

	endpoint := baseURL + internalauth.AgentActionPath
	var lastErr error
	for attempt := 0; attempt < 3; attempt++ {
		reqCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
		httpReq, reqErr := http.NewRequestWithContext(reqCtx, http.MethodPost, endpoint, bytes.NewReader(payload))
		if reqErr != nil {
			cancel()
			return out, &permanentControllerActionError{err: reqErr}
		}
		httpReq.Header.Set("Content-Type", "application/json")
		httpReq.Header.Set("Authorization", "Bearer "+bearer)

		resp, doErr := client.Do(httpReq)
		if doErr != nil {
			cancel()
			lastErr = doErr
			if ctx.Err() != nil {
				return out, ctx.Err()
			}
			if attempt < 2 {
				_ = a.refreshInternalAuthMaterial(ctx, true)
				time.Sleep(150 * time.Millisecond)
			}
			continue
		}
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 64*1024))
		_ = resp.Body.Close()
		cancel()

		out = workload.RestoreSlotResponse{}
		_ = json.Unmarshal(body, &out)
		if resp.StatusCode == http.StatusOK && out.OK {
			if !out.Granted && !out.WaveActive && out.RetryAfterMs <= 0 {
				out.Granted = true
			}
			return out, nil
		}
		errMsg := cmp.Or(strings.TrimSpace(out.Error), strings.TrimSpace(string(body)), resp.Status)
		lastErr = fmt.Errorf("controller agent-action %s returned %d: %s", req.Action, resp.StatusCode, errMsg)
		if resp.StatusCode == http.StatusBadRequest || resp.StatusCode == http.StatusForbidden || resp.StatusCode == http.StatusUnauthorized {
			return out, &permanentControllerActionError{
				statusCode: resp.StatusCode,
				denyReason: strings.TrimSpace(resp.Header.Get("X-Hibernaut-Deny-Reason")),
				err:        lastErr,
			}
		}
		if ctx.Err() != nil {
			return out, ctx.Err()
		}
		if attempt < 2 {
			_ = a.refreshInternalAuthMaterial(ctx, true)
			time.Sleep(150 * time.Millisecond)
		}
	}
	return out, lastErr
}

func (a *HibernautAgent) acquireRestoreSlot(ctx context.Context, pod *corev1.Pod, snapshotID string) (workload.RestoreSlotResponse, error) {
	if !a.useControllerProxy() || pod == nil {
		return workload.RestoreSlotResponse{
			AgentActionResponse: internalauth.AgentActionResponse{OK: true},
			Granted:             true,
		}, nil
	}
	resp, err := a.callControllerRestoreSlotAction(ctx, workload.RestoreSlotRequest{
		AgentActionRequest: internalauth.AgentActionRequest{
			Action:         workload.ActionAcquireRestoreSlot,
			PodNamespace:   pod.Namespace,
			PodName:        pod.Name,
			ExpectedPodUID: string(pod.UID),
			SnapshotID:     strings.TrimSpace(snapshotID),
		},
		PodUID:   string(pod.UID),
		GPUCount: workload.PodGPUCount(pod),
	})
	if err != nil {
		if ctx.Err() != nil {
			return workload.RestoreSlotResponse{}, ctx.Err()
		}
		// Never fail open on 400/401/403 or authentication errors; only fail open
		// with an explicit warning after transient transport/5xx retries are exhausted.
		if isPermanentControllerActionError(err) {
			a.log.Error(err, "Controller restore-slot acquisition rejected; refusing fail-open", "pod", pod.Name, "snapshotID", snapshotID)
			return workload.RestoreSlotResponse{}, err
		}
		a.log.Info("WARNING: Controller restore-slot acquisition exhausted transient retries; proceeding fail-open",
			"pod", pod.Name, "snapshotID", snapshotID, "error", err.Error())
		return workload.RestoreSlotResponse{
			AgentActionResponse: internalauth.AgentActionResponse{OK: true},
			Granted:             true,
		}, nil
	}
	return resp, nil
}

func (a *HibernautAgent) releaseRestoreSlot(ctx context.Context, pod *corev1.Pod, snapshotID string) {
	if !a.useControllerProxy() || pod == nil {
		return
	}
	_, err := a.callControllerRestoreSlotAction(ctx, workload.RestoreSlotRequest{
		AgentActionRequest: internalauth.AgentActionRequest{
			Action:         workload.ActionReleaseRestoreSlot,
			PodNamespace:   pod.Namespace,
			PodName:        pod.Name,
			ExpectedPodUID: string(pod.UID),
			SnapshotID:     strings.TrimSpace(snapshotID),
		},
		PodUID:   string(pod.UID),
		GPUCount: workload.PodGPUCount(pod),
	})
	if err != nil {
		a.log.V(1).Info("Controller restore-slot release returned error (slot TTL will expire automatically)", "pod", pod.Name, "error", err)
	}
}
