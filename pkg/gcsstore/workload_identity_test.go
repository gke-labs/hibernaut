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
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/require"

	"github.com/GoogleCloudPlatform/gke-hibernaut/pkg/metrics"
)

func buildTestJWT(issuer, audience string) string {
	hdr := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"RS256","typ":"JWT"}`))
	claimsBytes, _ := json.Marshal(map[string]interface{}{
		"iss": issuer,
		"aud": []string{audience},
		"exp": time.Now().Add(time.Hour).Unix(),
	})
	payload := base64.RawURLEncoding.EncodeToString(claimsBytes)
	sig := base64.RawURLEncoding.EncodeToString([]byte("test-sig"))
	return hdr + "." + payload + "." + sig
}

func TestWorkloadIdentitySTSExchangeAndIAMImpersonation(t *testing.T) {
	issuer := "https://container.googleapis.com/v1/projects/test-proj/locations/us-central1-a/clusters/spot-cluster"
	expectedAud := "identitynamespace:test-proj.svc.id.goog:" + issuer
	mintedJWT := buildTestJWT(issuer, "test-proj.svc.id.goog")

	var stsCalled, iamCalled, trCalled bool

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/computeMetadata/v1/project/project-id":
			_, _ = w.Write([]byte("test-proj"))
		case "/api/v1/namespaces/hibernaut-system/serviceaccounts/hibernaut-sa/token":
			trCalled = true
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]interface{}{
				"status": map[string]string{"token": mintedJWT},
			})
		case "/v1/token":
			stsCalled = true
			var body map[string]string
			require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
			require.Equal(t, expectedAud, body["audience"])
			require.Equal(t, mintedJWT, body["subjectToken"])
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]interface{}{
				"access_token": "sts-federated-token",
				"expires_in":   3600,
			})
		case "/v1/projects/-/serviceAccounts/spot-saver@test-proj.iam.gserviceaccount.com:generateAccessToken":
			iamCalled = true
			require.Equal(t, "Bearer sts-federated-token", r.Header.Get("Authorization"))
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]interface{}{
				"accessToken": "gsa-wi-final-token",
				"expireTime":  time.Now().UTC().Add(45 * time.Minute).Format(time.RFC3339),
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	tmpDir := t.TempDir()
	defaultKSAFile := filepath.Join(tmpDir, "ksa-token")
	require.NoError(t, os.WriteFile(defaultKSAFile, []byte("default-incluster-jwt"), 0o600))

	client := NewClient("test-bucket", "hibernaut")
	client.SetWorkloadIdentityConfigForTest(&WorkloadIdentityConfig{
		GCPServiceAccount:     "spot-saver@test-proj.iam.gserviceaccount.com",
		MetadataBaseURL:       srv.URL,
		STSTokenURL:           srv.URL + "/v1/token",
		IAMCredentialsBaseURL: srv.URL,
		ProjectedKSATokenFile: filepath.Join(tmpDir, "nonexistent-projected"),
		DefaultKSATokenFile:   defaultKSAFile,
		ServiceAccountName:    "hibernaut-sa",
		KubeAPIServerURL:      srv.URL,
	})

	tok, err := client.GetAccessToken(context.Background())
	require.NoError(t, err)
	require.Equal(t, "gsa-wi-final-token", tok)
	require.True(t, trCalled)
	require.True(t, stsCalled)
	require.True(t, iamCalled)
}

func TestWorkloadIdentityFallbackToMetadataServer(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/computeMetadata/v1/instance/service-accounts/default/email":
			_, _ = w.Write([]byte("spot-saver@test-proj.iam.gserviceaccount.com"))
		case "/computeMetadata/v1/instance/service-accounts/default/token":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]interface{}{
				"access_token": "gke-metadata-server-token",
				"expires_in":   1800,
			})
		default:
			http.Error(w, "sts disabled on cluster", http.StatusBadRequest)
		}
	}))
	defer srv.Close()

	client := NewClient("test-bucket", "hibernaut")
	client.SetWorkloadIdentityConfigForTest(&WorkloadIdentityConfig{
		GCPServiceAccount:     "spot-saver@test-proj.iam.gserviceaccount.com",
		MetadataBaseURL:       srv.URL,
		STSTokenURL:           srv.URL + "/v1/token",
		IAMCredentialsBaseURL: srv.URL,
		ProjectedKSATokenFile: "/nonexistent/ksa",
		DefaultKSATokenFile:   "/nonexistent/default",
	})

	tok, err := client.GetAccessToken(context.Background())
	require.NoError(t, err)
	require.Equal(t, "gke-metadata-server-token", tok)
}

func TestWave2DeterministicMetadataFallbackAndBoundTokenMinter(t *testing.T) {
	ctx := context.Background()
	issuer := "https://container.googleapis.com/v1/projects/test-proj/locations/europe-west4-a/clusters/spot-cluster"

	t.Run("no_GSA_no_WIF_pool_goes_straight_to_GCE_metadata_even_with_KSA_token_and_minter", func(t *testing.T) {
		var stsCalls, metaCalls, minterCalls int
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/v1/token":
				stsCalls++
				http.Error(w, "unexpected STS call when WIF is unconfigured", http.StatusBadRequest)
			case "/computeMetadata/v1/instance/service-accounts/default/token":
				metaCalls++
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(map[string]interface{}{
					"access_token": "vm-default-sa-token",
					"expires_in":   1800,
				})
			default:
				http.NotFound(w, r)
			}
		}))
		defer srv.Close()

		tmpDir := t.TempDir()
		ksaFile := filepath.Join(tmpDir, "token")
		require.NoError(t, os.WriteFile(ksaFile, []byte(buildTestJWT(issuer, "https://kubernetes.default.svc")), 0o600))

		client := NewClient("test-bucket", "hibernaut")
		client.SetBoundTokenMinter(func(_ context.Context, _ string) (string, error) {
			minterCalls++
			return buildTestJWT(issuer, "test-proj.svc.id.goog"), nil
		})
		client.SetWorkloadIdentityConfigForTest(&WorkloadIdentityConfig{
			MetadataBaseURL:         srv.URL,
			STSTokenURL:             srv.URL + "/v1/token",
			IAMCredentialsBaseURL:   srv.URL,
			ProjectedKSATokenFile:   ksaFile,
			DefaultKSATokenFile:     ksaFile,
			RequireWorkloadIdentity: false,
		})

		tok, err := client.GetAccessToken(ctx)
		require.NoError(t, err)
		require.Equal(t, "vm-default-sa-token", tok)
		require.Equal(t, 1, metaCalls)
		require.Equal(t, 0, stsCalls)
		require.Equal(t, 0, minterCalls)
	})

	t.Run("bound_token_minter_and_keyless_WIF_pool_exchange_without_agent_RBAC", func(t *testing.T) {
		var minterAudience string
		var stsCalls int
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/v1/token":
				stsCalls++
				var body map[string]string
				require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
				require.Equal(t, "identitynamespace:fleet-proj.svc.id.goog:"+issuer, body["audience"])
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(map[string]interface{}{
					"access_token": "keyless-wif-sts-token",
					"expires_in":   3600,
				})
			default:
				http.Error(w, "unexpected endpoint "+r.URL.Path, http.StatusForbidden)
			}
		}))
		defer srv.Close()

		client := NewClient("test-bucket", "hibernaut")
		client.SetBoundTokenMinter(func(_ context.Context, aud string) (string, error) {
			minterAudience = aud
			return buildTestJWT(issuer, aud), nil
		})
		client.SetWorkloadIdentityConfigForTest(&WorkloadIdentityConfig{
			WorkloadIdentityPool:    "fleet-proj.svc.id.goog",
			MetadataBaseURL:         srv.URL,
			STSTokenURL:             srv.URL + "/v1/token",
			ProjectedKSATokenFile:   "/nonexistent/projected-wi-token",
			DefaultKSATokenFile:     "/nonexistent/default-ksa-token",
			RequireWorkloadIdentity: true,
		})

		tok, err := client.GetAccessToken(ctx)
		require.NoError(t, err)
		require.Equal(t, "keyless-wif-sts-token", tok)
		require.Equal(t, "fleet-proj.svc.id.goog", minterAudience)
		require.Equal(t, 1, stsCalls)
	})

	t.Run("RequireWorkloadIdentity_auto_detects_project_pool_without_explicit_GSA_or_pool_and_refuses_VM_token", func(t *testing.T) {
		var minterAudience string
		var stsCalls, vmTokenCalls int
		failSTS := false
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/computeMetadata/v1/project/project-id":
				_, _ = w.Write([]byte("auto-proj"))
			case "/computeMetadata/v1/instance/service-accounts/default/token":
				vmTokenCalls++
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(map[string]interface{}{
					"access_token": "forbidden-vm-token",
					"expires_in":   1800,
				})
			case "/v1/token":
				stsCalls++
				if failSTS {
					http.Error(w, "sts temporary failure", http.StatusServiceUnavailable)
					return
				}
				var body map[string]string
				require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
				require.Equal(t, "identitynamespace:auto-proj.svc.id.goog:"+issuer, body["audience"])
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(map[string]interface{}{
					"access_token": "auto-pool-wif-token",
					"expires_in":   3600,
				})
			default:
				http.NotFound(w, r)
			}
		}))
		defer srv.Close()

		client := NewClient("test-bucket", "hibernaut")
		client.SetBoundTokenMinter(func(_ context.Context, aud string) (string, error) {
			minterAudience = aud
			return buildTestJWT(issuer, aud), nil
		})
		client.SetWorkloadIdentityConfigForTest(&WorkloadIdentityConfig{
			MetadataBaseURL:         srv.URL,
			STSTokenURL:             srv.URL + "/v1/token",
			ProjectedKSATokenFile:   "/nonexistent/projected-wi-token",
			DefaultKSATokenFile:     "/nonexistent/default-ksa-token",
			RequireWorkloadIdentity: true,
			AllowMetadataFallback:   true,
		})

		require.False(t, client.HasValidAccessToken())
		tok, err := client.GetAccessToken(ctx)
		require.NoError(t, err)
		require.Equal(t, "auto-pool-wif-token", tok)
		require.Equal(t, "auto-proj.svc.id.goog", minterAudience)
		require.Equal(t, 1, stsCalls)
		require.Equal(t, 0, vmTokenCalls)
		require.True(t, client.HasValidAccessToken())

		// When STS fails while RequireWorkloadIdentity=true and no GSA is set, must still refuse GCE VM token.
		client.invalidateAccessToken()
		failSTS = true
		_, err = client.GetAccessToken(ctx)
		require.Error(t, err)
		require.Contains(t, err.Error(), "GCP_REQUIRE_WORKLOAD_IDENTITY")
		require.Equal(t, 0, vmTokenCalls)
	})

	t.Run("background_token_refresh_rotates_token_and_records_failure_metric", func(t *testing.T) {
		var seq atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/computeMetadata/v1/instance/service-accounts/default/token" {
				http.NotFound(w, r)
				return
			}
			n := seq.Add(1)
			if n == 2 {
				http.Error(w, "metadata temporary error", http.StatusServiceUnavailable)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]interface{}{
				"access_token": "tok-" + string(rune('0'+n)),
				"expires_in":   3600,
			})
		}))
		defer srv.Close()

		client := NewClient("test-bucket", "hibernaut")
		client.SetWorkloadIdentityConfigForTest(&WorkloadIdentityConfig{
			MetadataBaseURL:         srv.URL,
			RequireWorkloadIdentity: false,
		})

		tok1, err := client.GetAccessToken(ctx)
		require.NoError(t, err)
		require.Equal(t, "tok-1", tok1)

		bgCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		client.StartBackgroundTokenRefresh(bgCtx, "agent_test", 15*time.Millisecond, logr.Discard())

		require.Eventually(t, func() bool {
			cur, gErr := client.GetAccessToken(ctx)
			return gErr == nil && cur != "tok-1"
		}, 2*time.Second, 10*time.Millisecond)
		require.Contains(t, metrics.Default().RenderText(), `hibernaut_token_refresh_failures_total{component="agent_test"}`)
	})
}
