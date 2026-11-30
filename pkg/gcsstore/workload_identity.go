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

package gcsstore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	mathrand "math/rand/v2"
	"net"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/go-logr/logr"

	"github.com/GoogleCloudPlatform/gke-hibernaut/pkg/metrics"
)

const (
	defaultMetadataBaseURL = "http://169.254.169.254"
	defaultSTSTokenURL     = "https://sts.googleapis.com/v1/token"
	defaultIAMCredsBaseURL = "https://iamcredentials.googleapis.com"
	defaultKSATokenPath    = "/var/run/secrets/kubernetes.io/serviceaccount/token"
	defaultKSANSPath       = "/var/run/secrets/kubernetes.io/serviceaccount/namespace"
	defaultKSACAPath       = "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt"
	projectedKSATokenPath  = "/etc/hibernaut/ksa/token"

	tokenRefreshTimeout        = 15 * time.Second
	proactiveRefreshWindow     = 10 * time.Minute
	proactiveErrorRetryBackoff = 2 * time.Second
)

// WorkloadIdentityConfig overrides endpoints and file paths for unit testing GKE Workload Identity
// token exchange without hitting live Google STS or GCE metadata servers.
type WorkloadIdentityConfig struct {
	GCPServiceAccount        string
	WorkloadIdentityPool     string
	WorkloadIdentityProvider string
	MetadataBaseURL          string
	STSTokenURL              string
	IAMCredentialsBaseURL    string
	ProjectedKSATokenFile    string
	DefaultKSATokenFile      string
	DefaultKSANamespaceFile  string
	DefaultKSACAFile         string
	ServiceAccountName       string
	KubeAPIServerURL         string
	RequireWorkloadIdentity  bool
	AllowMetadataFallback    bool
	MintBoundToken           func(ctx context.Context, audience string) (string, error)
}

// SetBoundTokenMinter configures a delegate (such as hibernaut-controller's node-scoped
// /internal/agent-action mint-wi-token endpoint) that mints short-lived audience-bound
// Kubernetes ServiceAccount tokens when ProjectedKSATokenFile is unavailable, avoiding
// any serviceaccounts/token RBAC grant on hibernaut-agent-sa.
func (c *Client) SetBoundTokenMinter(fn func(ctx context.Context, audience string) (string, error)) {
	if c == nil {
		return
	}
	ts := c.tokenState()
	ts.mu.Lock()
	ts.mintBoundToken = fn
	ts.configGen++
	ts.mu.Unlock()
}

type tokenRefreshCall struct {
	done chan struct{}
	tok  string
	err  error
}

func newPooledTokenHTTPClient(timeout time.Duration, rootCAs *x509.CertPool) *http.Client {
	dialer := &net.Dialer{
		Timeout:   10 * time.Second,
		KeepAlive: 30 * time.Second,
	}
	tr := &http.Transport{
		DialContext:           dialer.DialContext,
		MaxIdleConns:          8,
		MaxIdleConnsPerHost:   8,
		MaxConnsPerHost:       16,
		IdleConnTimeout:       60 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
	}
	if rootCAs != nil {
		tr.TLSClientConfig = &tls.Config{
			MinVersion: tls.VersionTLS12,
			RootCAs:    rootCAs,
		}
	}
	return &http.Client{
		Transport: tr,
		Timeout:   timeout,
	}
}

func (c *Client) pickTokenHTTPClient() *http.Client {
	if c != nil {
		// Use a custom c.httpClient only when explicitly overridden by a caller/test (not the
		// default storage data-plane pool c.httpClients[0], whose SSRF dialer intentionally
		// blocks link-local 169.254.169.254 and production loopback addresses while GCE Metadata
		// Server and Workload Identity token endpoints require reaching 169.254.169.254).
		if c.httpClient != nil && (len(c.httpClients) == 0 || c.httpClient != c.httpClients[0]) {
			return c.httpClient
		}
		ts := c.tokenState()
		ts.mu.RLock()
		hc := ts.httpClient
		ts.mu.RUnlock()
		if hc != nil {
			return hc
		}
		ts.mu.Lock()
		if ts.httpClient == nil {
			ts.httpClient = newPooledTokenHTTPClient(tokenRefreshTimeout, nil)
		}
		hc = ts.httpClient
		ts.mu.Unlock()
		return hc
	}
	return http.DefaultClient
}

func (c *Client) getKubeTokenHTTPClient(tokenURL, caFile string) *http.Client {
	ts := c.tokenState()
	var wantHash [32]byte
	var caPEM []byte
	useCustomCA := strings.HasPrefix(tokenURL, "https://") && caFile != ""
	if useCustomCA {
		if raw, err := os.ReadFile(caFile); err == nil && len(raw) > 0 {
			caPEM = raw
			wantHash = sha256.Sum256(raw)
		} else {
			useCustomCA = false
		}
	}

	ts.mu.RLock()
	if ts.kubeHTTPClient != nil && ts.kubeHasCustomCA == useCustomCA && (!useCustomCA || ts.kubeCAHash == wantHash) {
		hc := ts.kubeHTTPClient
		ts.mu.RUnlock()
		return hc
	}
	ts.mu.RUnlock()

	var pool *x509.CertPool
	if useCustomCA {
		p := x509.NewCertPool()
		if p.AppendCertsFromPEM(caPEM) {
			pool = p
		} else {
			useCustomCA = false
			wantHash = [32]byte{}
		}
	}

	ts.mu.Lock()
	defer ts.mu.Unlock()
	if ts.kubeHTTPClient != nil && ts.kubeHasCustomCA == useCustomCA && (!useCustomCA || ts.kubeCAHash == wantHash) {
		return ts.kubeHTTPClient
	}
	if ts.kubeHTTPClient != nil {
		ts.kubeHTTPClient.CloseIdleConnections()
	}
	// If no custom CA file is used and Client already has a custom overridden httpClient (e.g. TLS httptest.Server),
	// reuse its transport on a bounded-timeout client wrapper so sockets stay pooled without leaking.
	if !useCustomCA && c != nil && c.httpClient != nil && c.httpClient.Transport != nil && (len(c.httpClients) == 0 || c.httpClient != c.httpClients[0]) {
		ts.kubeHTTPClient = &http.Client{
			Transport: c.httpClient.Transport,
			Timeout:   5 * time.Second,
		}
	} else {
		ts.kubeHTTPClient = newPooledTokenHTTPClient(5*time.Second, pool)
	}
	ts.kubeHasCustomCA = useCustomCA
	ts.kubeCAHash = wantHash
	return ts.kubeHTTPClient
}

func extractJWTServiceAccount(jwtToken string) string {
	parts := strings.Split(strings.TrimSpace(jwtToken), ".")
	if len(parts) < 2 {
		return ""
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return ""
	}
	var claims struct {
		Subject string `json:"sub"`
	}
	if err := json.Unmarshal(payload, &claims); err != nil {
		return ""
	}
	// Kubernetes SA subject format: "system:serviceaccount:<namespace>:<sa-name>"
	subParts := strings.Split(strings.TrimSpace(claims.Subject), ":")
	if len(subParts) == 4 && subParts[0] == "system" && subParts[1] == "serviceaccount" && subParts[3] != "" {
		return subParts[3]
	}
	return ""
}

func defaultWorkloadIdentityConfigFromEnv() WorkloadIdentityConfig {
	saName := strings.TrimSpace(os.Getenv("POD_SERVICE_ACCOUNT"))
	if saName == "" {
		if rawTok, err := os.ReadFile(defaultKSATokenPath); err == nil {
			saName = extractJWTServiceAccount(string(rawTok))
		}
	}
	if saName == "" {
		saName = "hibernaut-agent-sa"
	}
	projTok := strings.TrimSpace(os.Getenv("GCP_KSA_TOKEN_FILE"))
	if projTok == "" {
		projTok = projectedKSATokenPath
	}
	kubeURL := strings.TrimSpace(os.Getenv("KUBE_API_SERVER_URL"))
	if kubeURL == "" {
		host := strings.TrimSpace(os.Getenv("KUBERNETES_SERVICE_HOST"))
		port := strings.TrimSpace(os.Getenv("KUBERNETES_SERVICE_PORT"))
		if host != "" && port != "" {
			kubeURL = fmt.Sprintf("https://%s:%s", host, port)
		}
	}
	return WorkloadIdentityConfig{
		GCPServiceAccount:        strings.TrimSpace(os.Getenv("GCP_SERVICE_ACCOUNT")),
		WorkloadIdentityPool:     strings.TrimSpace(os.Getenv("GCP_WORKLOAD_IDENTITY_POOL")),
		WorkloadIdentityProvider: strings.TrimSpace(os.Getenv("GCP_WORKLOAD_IDENTITY_PROVIDER")),
		MetadataBaseURL:          defaultMetadataBaseURL,
		STSTokenURL:              defaultSTSTokenURL,
		IAMCredentialsBaseURL:    defaultIAMCredsBaseURL,
		ProjectedKSATokenFile:    projTok,
		DefaultKSATokenFile:      defaultKSATokenPath,
		DefaultKSANamespaceFile:  defaultKSANSPath,
		DefaultKSACAFile:         defaultKSACAPath,
		ServiceAccountName:       saName,
		KubeAPIServerURL:         kubeURL,
		RequireWorkloadIdentity:  parseBoolEnv("GCP_REQUIRE_WORKLOAD_IDENTITY", false),
		AllowMetadataFallback:    parseBoolEnv("GCP_ALLOW_METADATA_FALLBACK", false),
	}
}

func extractJWTIssuer(jwtToken string) (string, error) {
	parts := strings.Split(strings.TrimSpace(jwtToken), ".")
	if len(parts) < 2 {
		return "", fmt.Errorf("invalid JWT format")
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return "", fmt.Errorf("decode JWT payload: %w", err)
	}
	var claims struct {
		Issuer string `json:"iss"`
	}
	if err := json.Unmarshal(payload, &claims); err != nil {
		return "", fmt.Errorf("unmarshal JWT claims: %w", err)
	}
	if strings.TrimSpace(claims.Issuer) == "" {
		return "", fmt.Errorf("JWT missing iss claim")
	}
	return strings.TrimSpace(claims.Issuer), nil
}

func projectFromGSAEmail(gsaEmail string) string {
	_, domain, ok := strings.Cut(strings.TrimSpace(gsaEmail), "@")
	if !ok {
		return ""
	}
	const suffix = ".iam.gserviceaccount.com"
	if strings.HasSuffix(domain, suffix) {
		return strings.TrimSuffix(domain, suffix)
	}
	return ""
}

func (c *Client) fetchMetadataText(ctx context.Context, metaBaseURL, relPath string) (string, error) {
	u := strings.TrimRight(metaBaseURL, "/") + relPath
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("Metadata-Flavor", "Google")
	resp, err := c.pickTokenHTTPClient().Do(req)
	if err != nil {
		return "", redactURLError(err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", err
	}
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("metadata %s status %d: %s", relPath, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	return strings.TrimSpace(string(body)), nil
}

func (c *Client) fetchMetadataOAuthToken(ctx context.Context, metaBaseURL string) (string, int, error) {
	u := strings.TrimRight(metaBaseURL, "/") + "/computeMetadata/v1/instance/service-accounts/default/token"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return "", 0, err
	}
	req.Header.Set("Metadata-Flavor", "Google")
	resp, err := c.pickTokenHTTPClient().Do(req)
	if err != nil {
		return "", 0, fmt.Errorf("fetch GCE metadata access token: %w", redactURLError(err))
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", 0, err
	}
	if resp.StatusCode != http.StatusOK {
		return "", 0, fmt.Errorf("GCE metadata token status %d: %s", resp.StatusCode, string(body))
	}
	var tok struct {
		AccessToken string `json:"access_token"`
		ExpiresIn   int    `json:"expires_in"`
	}
	if err := json.Unmarshal(body, &tok); err != nil || tok.AccessToken == "" {
		return "", 0, fmt.Errorf("decode GCE metadata token: %w", err)
	}
	return tok.AccessToken, tok.ExpiresIn, nil
}

func (c *Client) obtainBoundKSAToken(ctx context.Context, cfg WorkloadIdentityConfig, wiPool string) (string, error) {
	if cfg.ProjectedKSATokenFile != "" {
		if raw, err := os.ReadFile(cfg.ProjectedKSATokenFile); err == nil && strings.TrimSpace(string(raw)) != "" {
			return strings.TrimSpace(string(raw)), nil
		}
	}

	minter := cfg.MintBoundToken
	if minter == nil && c != nil {
		ts := c.tokenState()
		ts.mu.RLock()
		minter = ts.mintBoundToken
		ts.mu.RUnlock()
	}
	if minter != nil {
		if minted, mErr := minter(ctx, wiPool); mErr == nil && strings.TrimSpace(minted) != "" {
			return strings.TrimSpace(minted), nil
		}
	}

	// Mint a bound JWT with exact audience=<wiPool> via the Kubernetes TokenRequest subresource
	// when running in-cluster with namespace-scoped serviceaccounts/token permissions (hibernaut-controller).
	if cfg.KubeAPIServerURL != "" && cfg.DefaultKSATokenFile != "" {
		if bearerBytes, err := os.ReadFile(cfg.DefaultKSATokenFile); err == nil && strings.TrimSpace(string(bearerBytes)) != "" {
			ns := strings.TrimSpace(os.Getenv("POD_NAMESPACE"))
			if ns == "" && cfg.DefaultKSANamespaceFile != "" {
				if nsBytes, nErr := os.ReadFile(cfg.DefaultKSANamespaceFile); nErr == nil {
					ns = strings.TrimSpace(string(nsBytes))
				}
			}
			if ns == "" {
				ns = "hibernaut-system"
			}
			if minted, mErr := c.mintKubernetesTokenRequest(ctx, cfg, ns, strings.TrimSpace(string(bearerBytes)), wiPool); mErr == nil && minted != "" {
				return minted, nil
			}
		}
	}

	return "", fmt.Errorf("no Kubernetes ServiceAccount token available for Workload Identity")
}

func (c *Client) mintKubernetesTokenRequest(ctx context.Context, cfg WorkloadIdentityConfig, namespace, bearerToken, audience string) (string, error) {
	payload := map[string]interface{}{
		"apiVersion": "authentication.k8s.io/v1",
		"kind":       "TokenRequest",
		"spec": map[string]interface{}{
			"audiences":         []string{audience},
			"expirationSeconds": 3600,
		},
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return "", err
	}
	tokenURL := fmt.Sprintf("%s/api/v1/namespaces/%s/serviceaccounts/%s/token",
		strings.TrimRight(cfg.KubeAPIServerURL, "/"), namespace, cfg.ServiceAccountName)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, tokenURL, bytes.NewReader(body))
	if err != nil {
		return "", err
	}
	req.Header.Set("Authorization", "Bearer "+bearerToken)
	req.Header.Set("Content-Type", "application/json")

	httpClient := c.getKubeTokenHTTPClient(tokenURL, cfg.DefaultKSACAFile)
	resp, err := httpClient.Do(req)
	if err != nil {
		return "", redactURLError(err)
	}
	defer resp.Body.Close()
	respBytes, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", fmt.Errorf("TokenRequest HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(respBytes)))
	}
	var trResp struct {
		Status struct {
			Token string `json:"token"`
		} `json:"status"`
	}
	if err := json.Unmarshal(respBytes, &trResp); err != nil || strings.TrimSpace(trResp.Status.Token) == "" {
		return "", fmt.Errorf("decode TokenRequest response: %w", err)
	}
	return strings.TrimSpace(trResp.Status.Token), nil
}

var tokenExchangeRetryDelays = []time.Duration{
	150 * time.Millisecond,
	400 * time.Millisecond,
	400 * time.Millisecond,
}

func jitteredTokenRetryDelay(base time.Duration) time.Duration {
	if base <= 0 {
		return 0
	}
	spread := int64(base) / 5
	if spread <= 0 {
		return base
	}
	delta := mathrand.Int64N(2*spread+1) - spread
	return time.Duration(int64(base) + delta)
}

func isTransientTokenHTTPStatus(code int) bool {
	return code == http.StatusTooManyRequests || (code >= 500 && code < 600)
}

func isValidWIProjectSegment(proj string) bool {
	if proj == "" || strings.Contains(proj, "/") || strings.Contains(proj, "..") {
		return false
	}
	parts := strings.Split(proj, ":")
	if len(parts) > 2 {
		return false
	}
	for _, part := range parts {
		if part == "" {
			return false
		}
		for i := 0; i < len(part); i++ {
			ch := part[i]
			if !((ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') || ch == '-' || ch == '.') {
				return false
			}
		}
		if part[0] == '-' || part[0] == '.' || part[len(part)-1] == '-' || part[len(part)-1] == '.' {
			return false
		}
	}
	return true
}

// IsValidWorkloadIdentityPool reports whether pool matches the expected GKE Workload
// Identity pool format (<project>.svc.id.goog).
func IsValidWorkloadIdentityPool(pool string) bool {
	pool = strings.TrimSpace(pool)
	if pool == "" || len(pool) > 256 || strings.ContainsAny(pool, " \t\r\n") || strings.Contains(pool, "://") {
		return false
	}
	if !strings.HasSuffix(pool, ".svc.id.goog") {
		return false
	}
	proj := strings.TrimSuffix(pool, ".svc.id.goog")
	return isValidWIProjectSegment(proj)
}

// IsValidWorkloadIdentityAudience reports whether aud is a valid GKE Workload Identity
// pool or STS identitynamespace audience rooted at <project>.svc.id.goog.
func IsValidWorkloadIdentityAudience(aud string) bool {
	aud = strings.TrimSpace(aud)
	if aud == "" || len(aud) > 512 || strings.ContainsAny(aud, " \t\r\n") || strings.Contains(aud, "..") {
		return false
	}
	if strings.HasPrefix(aud, "identitynamespace:") {
		rest := strings.TrimPrefix(aud, "identitynamespace:")
		idx := strings.Index(rest, ".svc.id.goog")
		if idx <= 0 || !isValidWIProjectSegment(rest[:idx]) {
			return false
		}
		after := rest[idx+len(".svc.id.goog"):]
		return after == "" || (strings.HasPrefix(after, ":") && len(after) > 1)
	}
	if strings.Contains(aud, "://") {
		return false
	}
	idx := strings.Index(aud, ".svc.id.goog")
	if idx <= 0 || !isValidWIProjectSegment(aud[:idx]) {
		return false
	}
	after := aud[idx+len(".svc.id.goog"):]
	return after == "" || (strings.HasPrefix(after, "/") && len(after) > 1)
}

func (c *Client) exchangeWorkloadIdentityToken(ctx context.Context, cfg WorkloadIdentityConfig) (string, int, error) {
	wiPool := strings.TrimSpace(cfg.WorkloadIdentityPool)
	if wiPool == "" {
		if projID, err := c.fetchMetadataText(ctx, cfg.MetadataBaseURL, "/computeMetadata/v1/project/project-id"); err == nil && projID != "" {
			wiPool = projID + ".svc.id.goog"
		} else if gsaProj := projectFromGSAEmail(cfg.GCPServiceAccount); gsaProj != "" {
			wiPool = gsaProj + ".svc.id.goog"
		}
	}
	if wiPool == "" {
		return "", 0, fmt.Errorf("unable to resolve GKE Workload Identity pool")
	}
	if !IsValidWorkloadIdentityPool(wiPool) {
		return "", 0, fmt.Errorf("invalid GKE Workload Identity pool %q: expected <project>.svc.id.goog", wiPool)
	}

	ksaJWT, err := c.obtainBoundKSAToken(ctx, cfg, wiPool)
	if err != nil {
		return "", 0, err
	}

	audience := cfg.WorkloadIdentityProvider
	if audience == "" {
		issuer, issErr := extractJWTIssuer(ksaJWT)
		if issErr != nil {
			return "", 0, issErr
		}
		audience = fmt.Sprintf("identitynamespace:%s:%s", wiPool, issuer)
	} else if !strings.HasPrefix(audience, "identitynamespace:") && !strings.HasPrefix(audience, "//iam.googleapis.com/") {
		audience = fmt.Sprintf("identitynamespace:%s:%s", wiPool, audience)
	}

	stsPayload := map[string]string{
		"audience":           audience,
		"grantType":          "urn:ietf:params:oauth:grant-type:token-exchange",
		"requestedTokenType": "urn:ietf:params:oauth:token-type:access_token",
		"scope":              "https://www.googleapis.com/auth/cloud-platform",
		"subjectToken":       ksaJWT,
		"subjectTokenType":   "urn:ietf:params:oauth:token-type:jwt",
	}
	stsBody, err := json.Marshal(stsPayload)
	if err != nil {
		return "", 0, err
	}

	var stsRespBytes []byte
	var lastSTSErr error
	maxAttempts := 1 + len(tokenExchangeRetryDelays)
	for attempt := 0; attempt < maxAttempts; attempt++ {
		if attempt > 0 {
			if sErr := sleepWithContext(ctx, jitteredTokenRetryDelay(tokenExchangeRetryDelays[attempt-1])); sErr != nil {
				return "", 0, sErr
			}
		}
		stsReq, reqErr := http.NewRequestWithContext(ctx, http.MethodPost, cfg.STSTokenURL, bytes.NewReader(stsBody))
		if reqErr != nil {
			return "", 0, reqErr
		}
		stsReq.Header.Set("Content-Type", "application/json")
		stsResp, doErr := c.pickTokenHTTPClient().Do(stsReq)
		if doErr != nil {
			lastSTSErr = fmt.Errorf("STS token exchange request: %w", redactURLError(doErr))
			if ctx != nil && ctx.Err() != nil {
				return "", 0, lastSTSErr
			}
			continue
		}
		bodyBytes, readErr := io.ReadAll(stsResp.Body)
		_ = stsResp.Body.Close()
		if readErr != nil {
			lastSTSErr = readErr
			if ctx != nil && ctx.Err() != nil {
				return "", 0, lastSTSErr
			}
			continue
		}
		if stsResp.StatusCode == http.StatusOK {
			stsRespBytes = bodyBytes
			lastSTSErr = nil
			break
		}
		lastSTSErr = fmt.Errorf("STS HTTP %d: %s", stsResp.StatusCode, strings.TrimSpace(string(bodyBytes)))
		if !isTransientTokenHTTPStatus(stsResp.StatusCode) {
			return "", 0, lastSTSErr
		}
	}
	if lastSTSErr != nil {
		return "", 0, lastSTSErr
	}

	var federated struct {
		AccessToken string `json:"access_token"`
		ExpiresIn   int    `json:"expires_in"`
	}
	if err := json.Unmarshal(stsRespBytes, &federated); err != nil || federated.AccessToken == "" {
		return "", 0, fmt.Errorf("decode STS token response: %w", err)
	}
	if cfg.GCPServiceAccount == "" || !strings.Contains(cfg.GCPServiceAccount, "@") {
		exp := federated.ExpiresIn
		if exp <= 0 {
			exp = 3600
		}
		return federated.AccessToken, exp, nil
	}
	return c.generateIAMServiceAccountToken(ctx, cfg.IAMCredentialsBaseURL, cfg.GCPServiceAccount, federated.AccessToken)
}

func (c *Client) generateIAMServiceAccountToken(ctx context.Context, iamBaseURL, gsaEmail, authToken string) (string, int, error) {
	u := fmt.Sprintf("%s/v1/projects/-/serviceAccounts/%s:generateAccessToken",
		strings.TrimRight(iamBaseURL, "/"), gsaEmail)
	payload := map[string]interface{}{
		"scope": []string{
			"https://www.googleapis.com/auth/devstorage.full_control",
			"https://www.googleapis.com/auth/cloud-platform",
		},
		"lifetime": "3600s",
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return "", 0, err
	}

	var respBytes []byte
	var lastIAMErr error
	maxAttempts := 1 + len(tokenExchangeRetryDelays)
	for attempt := 0; attempt < maxAttempts; attempt++ {
		if attempt > 0 {
			if sErr := sleepWithContext(ctx, jitteredTokenRetryDelay(tokenExchangeRetryDelays[attempt-1])); sErr != nil {
				return "", 0, sErr
			}
		}
		req, reqErr := http.NewRequestWithContext(ctx, http.MethodPost, u, bytes.NewReader(body))
		if reqErr != nil {
			return "", 0, reqErr
		}
		req.Header.Set("Authorization", "Bearer "+authToken)
		req.Header.Set("Content-Type", "application/json")
		resp, doErr := c.pickTokenHTTPClient().Do(req)
		if doErr != nil {
			lastIAMErr = fmt.Errorf("IAM generateAccessToken request: %w", redactURLError(doErr))
			if ctx != nil && ctx.Err() != nil {
				return "", 0, lastIAMErr
			}
			continue
		}
		readBytes, readErr := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if readErr != nil {
			lastIAMErr = readErr
			if ctx != nil && ctx.Err() != nil {
				return "", 0, lastIAMErr
			}
			continue
		}
		if resp.StatusCode == http.StatusOK {
			respBytes = readBytes
			lastIAMErr = nil
			break
		}
		lastIAMErr = fmt.Errorf("IAM generateAccessToken HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(readBytes)))
		if !isTransientTokenHTTPStatus(resp.StatusCode) {
			return "", 0, lastIAMErr
		}
	}
	if lastIAMErr != nil {
		return "", 0, lastIAMErr
	}
	var iamResp struct {
		AccessToken string `json:"accessToken"`
		ExpireTime  string `json:"expireTime"`
	}
	if err := json.Unmarshal(respBytes, &iamResp); err != nil || iamResp.AccessToken == "" {
		return "", 0, fmt.Errorf("decode IAM generateAccessToken response: %w", err)
	}
	expiresIn := 3600
	if iamResp.ExpireTime != "" {
		if t, pErr := time.Parse(time.RFC3339, iamResp.ExpireTime); pErr == nil {
			if rem := int(time.Until(t).Seconds()); rem > 0 {
				expiresIn = rem
			}
		}
	}
	return iamResp.AccessToken, expiresIn, nil
}

func (c *Client) mintAccessTokenOnce(ctx context.Context, cfgOverride *WorkloadIdentityConfig) (string, int, error) {
	cfg := defaultWorkloadIdentityConfigFromEnv()
	if cfgOverride != nil {
		cfg = *cfgOverride
	}
	hasGSA := strings.TrimSpace(cfg.GCPServiceAccount) != ""
	hasPool := strings.TrimSpace(cfg.WorkloadIdentityPool) != ""
	if cfg.RequireWorkloadIdentity || hasGSA || hasPool {
		accessToken, expiresIn, err := c.exchangeWorkloadIdentityToken(ctx, cfg)
		if err != nil && hasGSA {
			metaTok, metaExp, metaErr := c.fetchMetadataOAuthToken(ctx, cfg.MetadataBaseURL)
			if metaErr == nil {
				metaEmail, emailErr := c.fetchMetadataText(ctx, cfg.MetadataBaseURL, "/computeMetadata/v1/instance/service-accounts/default/email")
				if emailErr == nil && strings.EqualFold(metaEmail, cfg.GCPServiceAccount) {
					accessToken, expiresIn, err = metaTok, metaExp, nil
				} else if !cfg.RequireWorkloadIdentity {
					if impTok, impExp, impErr := c.generateIAMServiceAccountToken(ctx, cfg.IAMCredentialsBaseURL, cfg.GCPServiceAccount, metaTok); impErr == nil {
						accessToken, expiresIn, err = impTok, impExp, nil
					} else if cfg.AllowMetadataFallback {
						accessToken, expiresIn, err = metaTok, metaExp, nil
					}
				}
			}
		} else if err != nil && !cfg.RequireWorkloadIdentity && cfg.AllowMetadataFallback {
			if metaTok, metaExp, metaErr := c.fetchMetadataOAuthToken(ctx, cfg.MetadataBaseURL); metaErr == nil {
				accessToken, expiresIn, err = metaTok, metaExp, nil
			}
		}
		if err != nil && cfg.RequireWorkloadIdentity {
			err = fmt.Errorf("GCP_REQUIRE_WORKLOAD_IDENTITY=true: Workload Identity token exchange failed (refusing GCE default VM service account): %w", err)
		}
		return accessToken, expiresIn, err
	}
	// When neither GCPServiceAccount nor WorkloadIdentityPool is configured and
	// RequireWorkloadIdentity is false, go deterministically to GCE Metadata Server without
	// probing ProjectedKSATokenFile or Google STS.
	return c.fetchMetadataOAuthToken(ctx, cfg.MetadataBaseURL)
}

// HasValidAccessToken reports whether c currently holds a non-expired OAuth2 access token
// (or GCE_ACCESS_TOKEN override), or valid static S3 credentials when Provider == "s3",
// allowing /readyz probes to gate readiness on initial credential verification.
func (c *Client) HasValidAccessToken() bool {
	if c == nil {
		return false
	}
	if c.IsS3() {
		return c.ValidateEndpoint() == nil &&
			strings.TrimSpace(c.S3.AccessKeyID) != "" &&
			strings.TrimSpace(c.S3.SecretAccessKey) != ""
	}
	ts := c.tokenState()
	now := time.Now()
	ts.mu.RLock()
	wiCfgNil := ts.wiConfig == nil
	tok := ts.cachedToken
	exp := ts.tokenExpiry
	ts.mu.RUnlock()
	if wiCfgNil && os.Getenv("GCE_ACCESS_TOKEN") != "" {
		return true
	}
	return tok != "" && now.Before(exp)
}

// RefreshAccessToken triggers an immediate OAuth2 / Workload Identity token mint and updates
// the cached token in place without invalidating any still-unexpired cached token on transient error.
// When Provider == "s3", it validates static S3 credentials without making GCE metadata or STS calls.
func (c *Client) RefreshAccessToken(ctx context.Context) error {
	if c == nil {
		return fmt.Errorf("nil gcsstore Client")
	}
	if c.IsS3() {
		if err := c.ValidateEndpoint(); err != nil {
			return c.redactClientError(err)
		}
		if strings.TrimSpace(c.S3.AccessKeyID) == "" || strings.TrimSpace(c.S3.SecretAccessKey) == "" {
			return fmt.Errorf("missing S3 static credentials (AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY required)")
		}
		return nil
	}
	ts := c.tokenState()
	ts.mu.Lock()
	if ts.wiConfig == nil && os.Getenv("GCE_ACCESS_TOKEN") != "" {
		ts.mu.Unlock()
		return nil
	}
	call := c.ensureTokenRefreshInFlightLocked(ctx, ts, true)
	ts.mu.Unlock()

	if ctx != nil && ctx.Done() != nil {
		select {
		case <-call.done:
		case <-ctx.Done():
			return ctx.Err()
		}
	} else {
		<-call.done
	}
	return call.err
}

// StartBackgroundTokenRefresh runs a background loop refreshing the GCS OAuth2 / Workload Identity
// token every ~25 to 30 minutes (default baseInterval = 25m with [0, baseInterval/5) jitter) so
// foreground preemption captures on idle nodes never pay STS/TokenRequest latency.
// When Provider == "s3", static credentials require no background refresh and this is a no-op.
func (c *Client) StartBackgroundTokenRefresh(ctx context.Context, component string, baseInterval time.Duration, log logr.Logger) {
	if c == nil || c.IsS3() {
		return
	}
	if baseInterval <= 0 {
		baseInterval = 25 * time.Minute
	}
	if strings.TrimSpace(component) == "" {
		component = "unknown"
	}
	go func() {
		nextWait := func(afterFailure bool) time.Duration {
			if afterFailure {
				return min(baseInterval, time.Minute)
			}
			jitterMax := baseInterval / 5
			if jitterMax <= 0 {
				return baseInterval
			}
			return baseInterval + time.Duration(mathrand.Int64N(int64(jitterMax)))
		}
		lastFailed := false
		for {
			wait := nextWait(lastFailed)
			timer := time.NewTimer(wait)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
			if err := c.RefreshAccessToken(ctx); err != nil {
				if ctx.Err() != nil {
					return
				}
				lastFailed = true
				metrics.RecordTokenRefreshFailure(component)
				log.Error(err, "Background GCS token refresh failed; will retry before token expiry", "component", component)
				continue
			}
			lastFailed = false
		}
	}()
}

func (c *Client) ensureTokenRefreshInFlightLocked(ctx context.Context, ts *tokenState, isProactive bool) *tokenRefreshCall {
	if ts.inFlight != nil {
		return ts.inFlight
	}
	call := &tokenRefreshCall{done: make(chan struct{})}
	var cfgCopy *WorkloadIdentityConfig
	if ts.wiConfig != nil {
		cp := *ts.wiConfig
		cfgCopy = &cp
	}
	startGen := ts.configGen
	ts.inFlight = call
	if isProactive {
		ts.proactiveTriggered = true
	}
	ts.bgWG.Add(1)

	baseCtx := context.Background()
	if ctx != nil {
		baseCtx = context.WithoutCancel(ctx)
	}
	go func() {
		defer ts.bgWG.Done()
		refreshCtx, cancel := context.WithTimeout(baseCtx, tokenRefreshTimeout)
		tok, expiresIn, err := c.mintAccessTokenOnce(refreshCtx, cfgCopy)
		cancel()

		now := time.Now()
		ts.mu.Lock()
		call.tok = tok
		call.err = err
		if ts.inFlight == call {
			ts.inFlight = nil
		}
		if ts.configGen == startGen {
			if err == nil && tok != "" {
				if expiresIn <= 0 {
					expiresIn = 3600
				}
				rawExpiry := now.Add(time.Duration(expiresIn) * time.Second)
				expirySec := expiresIn - 60
				if expiresIn <= 60 {
					expirySec = max(1, expiresIn)
				} else if expirySec < 10 {
					expirySec = 10
				}
				ts.cachedToken = tok
				ts.tokenExpiry = now.Add(time.Duration(expirySec) * time.Second)
				ts.tokenRawExpiry = rawExpiry
				if isProactive && expiresIn <= int(proactiveRefreshWindow.Seconds()) {
					// Avoid tight background spin if STS/metadata intentionally issues short-lived tokens.
					cooldown := min(30*time.Second, max(time.Second, time.Duration(expiresIn/2)*time.Second))
					ts.proactiveTriggered = false
					ts.proactiveRetryAfter = now.Add(cooldown)
				} else {
					ts.proactiveTriggered = false
					ts.proactiveRetryAfter = time.Time{}
				}
			} else if isProactive {
				ts.proactiveTriggered = false
				ts.proactiveRetryAfter = now.Add(proactiveErrorRetryBackoff)
			}
		}
		close(call.done)
		ts.mu.Unlock()
	}()
	return call
}
