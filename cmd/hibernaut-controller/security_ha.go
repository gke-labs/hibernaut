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
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/go-logr/logr"
	authenticationv1 "k8s.io/api/authentication/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/leaderelection"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
	"k8s.io/client-go/util/retry"
	"k8s.io/utils/ptr"

	"github.com/gke-labs/hibernaut/pkg/events"
	"github.com/gke-labs/hibernaut/pkg/gang"
	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/internalauth"
	"github.com/gke-labs/hibernaut/pkg/metrics"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

const (
	defaultHibernautInitImage  = "gke-hibernaut:v0.3.0"
	leaderElectionLeaseName    = "hibernaut-controller-leader"
	restoreSlotsConfigMapName  = "hibernaut-restore-slots"
	restoreSlotWaiterStaleTTL  = 15 * time.Second
	tlsRotateBeforeExpiry      = 30 * 24 * time.Hour
	defaultOrphanSweepGrace    = 30 * time.Minute
	workloadStateHeartbeat     = 30 * time.Minute
	annIndependentTasks        = "hibernaut.gke.io/independent-tasks"
	annEntrypointContainer     = "hibernaut.gke.io/entrypoint-container"
	tokenReviewCacheTTL        = 30 * time.Second
	maxTokenReviewCacheEntries = 8192
)

type cachedTokenReviewEntry struct {
	username   string
	boundNodes []string
	expiresAt  time.Time
}

func resolveRequireManifestHMAC() bool {
	return parseControllerBoolEnv("HIBERNAUT_REQUIRE_MANIFEST_HMAC",
		parseControllerBoolEnv("GCS_REQUIRE_SIGNED_MANIFESTS", true))
}

func extractManifestKeysFromSecretData(data map[string][]byte, keyName, prevKeyName string) (manifestKey, prevKey []byte) {
	if len(data) == 0 {
		return nil, nil
	}
	manifestKey = slices.Clone(bytes.TrimSpace(data[keyName]))
	if len(manifestKey) == 0 && keyName == internalauth.SecretKeyManifestHMAC {
		manifestKey = slices.Clone(bytes.TrimSpace(data["hmac-key"]))
	}
	prevKey = slices.Clone(bytes.TrimSpace(data[prevKeyName]))
	if len(prevKey) == 0 && prevKeyName == internalauth.SecretKeyPreviousManifestHMAC {
		prevKey = slices.Clone(bytes.TrimSpace(data["previous-hmac-key"]))
	}
	return manifestKey, prevKey
}

func resolvePreviousManifestHMACKey(ctx context.Context, clientset kubernetes.Interface, namespace string) []byte {
	envKey := strings.TrimSpace(os.Getenv("HIBERNAUT_MANIFEST_HMAC_KEY"))
	if clientset != nil {
		namespace = cmp.Or(strings.TrimSpace(namespace), "hibernaut-system")
		if customSecName := strings.TrimSpace(os.Getenv("HIBERNAUT_MANIFEST_HMAC_SECRET_NAME")); customSecName != "" {
			customKeyName := cmp.Or(strings.TrimSpace(os.Getenv("HIBERNAUT_MANIFEST_HMAC_SECRET_KEY")), internalauth.SecretKeyManifestHMAC)
			customPrevKeyName := cmp.Or(strings.TrimSpace(os.Getenv("HIBERNAUT_MANIFEST_HMAC_PREVIOUS_KEY")), internalauth.SecretKeyPreviousManifestHMAC)
			if customSec, cErr := clientset.CoreV1().Secrets(namespace).Get(ctx, customSecName, metav1.GetOptions{}); cErr == nil && customSec != nil {
				mk, prev := extractManifestKeysFromSecretData(customSec.Data, customKeyName, customPrevKeyName)
				if len(mk) > 0 {
					return prev
				}
			}
			if envPrev := strings.TrimSpace(os.Getenv("HIBERNAUT_PREVIOUS_MANIFEST_HMAC_KEY")); envPrev != "" {
				return []byte(envPrev)
			}
			return nil
		}
		if sec, err := clientset.CoreV1().Secrets(namespace).Get(ctx, internalauth.InternalAuthSecretName, metav1.GetOptions{}); err == nil && sec != nil {
			mk, prev := extractManifestKeysFromSecretData(sec.Data, internalauth.SecretKeyManifestHMAC, internalauth.SecretKeyPreviousManifestHMAC)
			if len(prev) > 0 {
				return prev
			}
			if len(mk) > 0 {
				_, hasExplicitPrev := sec.Data[internalauth.SecretKeyPreviousManifestHMAC]
				if !hasExplicitPrev {
					_, hasExplicitPrev = sec.Data["previous-hmac-key"]
				}
				if hasExplicitPrev || envKey == "" || !bytes.Equal(mk, []byte(envKey)) {
					return nil
				}
			}
		}
	}
	if envPrev := strings.TrimSpace(os.Getenv("HIBERNAUT_PREVIOUS_MANIFEST_HMAC_KEY")); envPrev != "" {
		return []byte(envPrev)
	}
	return nil
}

func parseCertKeyPairWithExpiryCheckAt(certPEM, keyPEM []byte, minRemaining time.Duration, now time.Time) (tls.Certificate, bool) {
	if len(certPEM) == 0 || len(keyPEM) == 0 {
		return tls.Certificate{}, false
	}
	pair, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		return tls.Certificate{}, false
	}
	block, _ := pem.Decode(certPEM)
	if block == nil {
		return tls.Certificate{}, false
	}
	leaf, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		return tls.Certificate{}, false
	}
	if leaf.NotAfter.Sub(now) < minRemaining {
		return tls.Certificate{}, false
	}
	pair.Leaf = leaf
	return pair, true
}

func parseCertKeyPairWithExpiryCheck(certPEM, keyPEM []byte, minRemaining time.Duration) (tls.Certificate, bool) {
	return parseCertKeyPairWithExpiryCheckAt(certPEM, keyPEM, minRemaining, time.Now())
}

// mergeActiveCACertificatesPEM preserves all non-expired CA certificates from existingCAPEM
// alongside newCertPEM so rotating the webhook certificate causes zero downtime for in-flight
// kube-apiserver and hibernaut-agent TLS clients.
func mergeActiveCACertificatesPEM(existingCAPEM, newCertPEM []byte, now time.Time) []byte {
	var out bytes.Buffer
	var seenRaw [][]byte
	appendBlock := func(rawCert []byte, allowNew bool) {
		for _, prev := range seenRaw {
			if bytes.Equal(prev, rawCert) {
				return
			}
		}
		cert, err := x509.ParseCertificate(rawCert)
		if err != nil {
			return
		}
		if !allowNew && !now.Before(cert.NotAfter) {
			return
		}
		seenRaw = append(seenRaw, rawCert)
		_ = pem.Encode(&out, &pem.Block{Type: "CERTIFICATE", Bytes: rawCert})
	}
	rest := existingCAPEM
	for len(rest) > 0 {
		var blk *pem.Block
		blk, rest = pem.Decode(rest)
		if blk == nil {
			break
		}
		if blk.Type == "CERTIFICATE" {
			appendBlock(blk.Bytes, false)
		}
	}
	restNew := newCertPEM
	for len(restNew) > 0 {
		var blk *pem.Block
		blk, restNew = pem.Decode(restNew)
		if blk == nil {
			break
		}
		if blk.Type == "CERTIFICATE" {
			appendBlock(blk.Bytes, true)
		}
	}
	if out.Len() == 0 {
		return slices.Clone(newCertPEM)
	}
	return out.Bytes()
}

// ensureSharedControllerSecrets bootstraps or loads:
//  1. Secret hibernaut-webhook-tls (tls.crt, tls.key, ca.crt) so all controller replicas
//     serve /mutate-pods and /internal/agent-action with the exact same TLS certificate.
//  2. Secret hibernaut-internal-auth (prestop-hmac-key, manifest-hmac-key, ca.crt) so
//     all controller replicas and hibernaut-agent pods share identical HMAC keys and CA.
func ensureSharedControllerSecrets(
	ctx context.Context,
	clientset kubernetes.Interface,
	namespace, svcName string,
) (tls.Certificate, []byte, []byte, []byte, error) {
	return ensureSharedControllerSecretsAt(ctx, clientset, namespace, svcName, time.Now())
}

func ensureSharedControllerSecretsAt(
	ctx context.Context,
	clientset kubernetes.Interface,
	namespace, svcName string,
	now time.Time,
) (tls.Certificate, []byte, []byte, []byte, error) {
	namespace = cmp.Or(strings.TrimSpace(namespace), "hibernaut-system")
	svcName = cmp.Or(strings.TrimSpace(svcName), "hibernaut-controller")

	var tlsCert tls.Certificate
	var caPEM []byte
	var previousCAPEM []byte

	existingTLS, err := clientset.CoreV1().Secrets(namespace).Get(ctx, internalauth.WebhookTLSSecretName, metav1.GetOptions{})
	if err != nil {
		if !apierrors.IsNotFound(err) {
			return tls.Certificate{}, nil, nil, nil, fmt.Errorf("get %s secret: %w", internalauth.WebhookTLSSecretName, err)
		}
		existingTLS = nil
	} else if existingTLS != nil {
		previousCAPEM = existingTLS.Data[internalauth.SecretKeyCACert]
		if len(previousCAPEM) == 0 {
			previousCAPEM = existingTLS.Data[internalauth.SecretKeyTLSCert]
		}
		if pair, valid := parseCertKeyPairWithExpiryCheckAt(
			existingTLS.Data[internalauth.SecretKeyTLSCert],
			existingTLS.Data[internalauth.SecretKeyTLSKey],
			tlsRotateBeforeExpiry,
			now,
		); valid {
			tlsCert = pair
			caPEM = mergeActiveCACertificatesPEM(previousCAPEM, existingTLS.Data[internalauth.SecretKeyTLSCert], now)
		}
	}

	if len(caPEM) == 0 {
		certBytes, keyBytes, genErr := generateWebhookTLSPEMAt(svcName, namespace, now)
		if genErr != nil {
			return tls.Certificate{}, nil, nil, nil, genErr
		}
		mergedCA := mergeActiveCACertificatesPEM(previousCAPEM, certBytes, now)
		sec := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{
				Name:      internalauth.WebhookTLSSecretName,
				Namespace: namespace,
			},
			Type: corev1.SecretTypeTLS,
			Data: map[string][]byte{
				internalauth.SecretKeyTLSCert: certBytes,
				internalauth.SecretKeyTLSKey:  keyBytes,
				internalauth.SecretKeyCACert:  mergedCA,
			},
		}
		if existingTLS == nil {
			created, cErr := clientset.CoreV1().Secrets(namespace).Create(ctx, sec, metav1.CreateOptions{})
			if cErr != nil {
				if !apierrors.IsAlreadyExists(cErr) {
					return tls.Certificate{}, nil, nil, nil, fmt.Errorf("create %s secret: %w", internalauth.WebhookTLSSecretName, cErr)
				}
				winner, gErr := clientset.CoreV1().Secrets(namespace).Get(ctx, internalauth.WebhookTLSSecretName, metav1.GetOptions{})
				if gErr != nil {
					return tls.Certificate{}, nil, nil, nil, fmt.Errorf("get winning %s secret: %w", internalauth.WebhookTLSSecretName, gErr)
				}
				created = winner
			}
			certBytes = created.Data[internalauth.SecretKeyTLSCert]
			keyBytes = created.Data[internalauth.SecretKeyTLSKey]
			caPEM = created.Data[internalauth.SecretKeyCACert]
			if len(caPEM) == 0 {
				caPEM = certBytes
			}
		} else {
			existingTLS.Data = sec.Data
			updated, uErr := clientset.CoreV1().Secrets(namespace).Update(ctx, existingTLS, metav1.UpdateOptions{})
			if uErr != nil {
				return tls.Certificate{}, nil, nil, nil, fmt.Errorf("rotate %s secret: %w", internalauth.WebhookTLSSecretName, uErr)
			}
			certBytes = updated.Data[internalauth.SecretKeyTLSCert]
			keyBytes = updated.Data[internalauth.SecretKeyTLSKey]
			caPEM = updated.Data[internalauth.SecretKeyCACert]
			if len(caPEM) == 0 {
				caPEM = certBytes
			}
		}
		pair, pErr := tls.X509KeyPair(certBytes, keyBytes)
		if pErr != nil {
			return tls.Certificate{}, nil, nil, nil, fmt.Errorf("load shared webhook X509 keypair: %w", pErr)
		}
		if blk, _ := pem.Decode(certBytes); blk != nil {
			if leaf, lErr := x509.ParseCertificate(blk.Bytes); lErr == nil {
				pair.Leaf = leaf
			}
		}
		tlsCert = pair
	}

	// Ensure shared hibernaut-internal-auth Secret for /prestop HMAC, manifest HMAC, and internal CA.
	envManifestKey := strings.TrimSpace(os.Getenv("HIBERNAUT_MANIFEST_HMAC_KEY"))
	authSec, aErr := clientset.CoreV1().Secrets(namespace).Get(ctx, internalauth.InternalAuthSecretName, metav1.GetOptions{})
	if aErr != nil {
		if !apierrors.IsNotFound(aErr) {
			return tls.Certificate{}, nil, nil, nil, fmt.Errorf("get %s secret: %w", internalauth.InternalAuthSecretName, aErr)
		}
		prestopHex, rErr := internalauth.GenerateRandomHex(32)
		if rErr != nil {
			return tls.Certificate{}, nil, nil, nil, rErr
		}
		manifestKeyStr := envManifestKey
		if manifestKeyStr == "" {
			manifestKeyStr, rErr = internalauth.GenerateRandomHex(32)
			if rErr != nil {
				return tls.Certificate{}, nil, nil, nil, rErr
			}
		}
		newAuth := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{
				Name:      internalauth.InternalAuthSecretName,
				Namespace: namespace,
			},
			Type: corev1.SecretTypeOpaque,
			Data: map[string][]byte{
				internalauth.SecretKeyPrestopHMAC:  []byte(prestopHex),
				internalauth.SecretKeyManifestHMAC: []byte(manifestKeyStr),
				internalauth.SecretKeyCACert:       caPEM,
			},
		}
		createdAuth, cErr := clientset.CoreV1().Secrets(namespace).Create(ctx, newAuth, metav1.CreateOptions{})
		if cErr != nil {
			if !apierrors.IsAlreadyExists(cErr) {
				return tls.Certificate{}, nil, nil, nil, fmt.Errorf("create %s secret: %w", internalauth.InternalAuthSecretName, cErr)
			}
			winnerAuth, gErr := clientset.CoreV1().Secrets(namespace).Get(ctx, internalauth.InternalAuthSecretName, metav1.GetOptions{})
			if gErr != nil {
				return tls.Certificate{}, nil, nil, nil, fmt.Errorf("get winning %s secret: %w", internalauth.InternalAuthSecretName, gErr)
			}
			authSec = winnerAuth
		} else {
			authSec = createdAuth
		}
	} else {
		attempt := 0
		if uErr := retry.RetryOnConflict(retry.DefaultRetry, func() error {
			if attempt > 0 {
				freshAuth, gErr := clientset.CoreV1().Secrets(namespace).Get(ctx, internalauth.InternalAuthSecretName, metav1.GetOptions{})
				if gErr != nil {
					return gErr
				}
				authSec = freshAuth
			}
			attempt++

			cand := authSec.DeepCopy()
			needsUpdate := false
			if cand.Data == nil {
				cand.Data = make(map[string][]byte)
			}
			if len(bytes.TrimSpace(cand.Data[internalauth.SecretKeyPrestopHMAC])) == 0 {
				h, rErr := internalauth.GenerateRandomHex(32)
				if rErr != nil {
					return rErr
				}
				cand.Data[internalauth.SecretKeyPrestopHMAC] = []byte(h)
				needsUpdate = true
			}
			curManifestKey := bytes.TrimSpace(cand.Data[internalauth.SecretKeyManifestHMAC])
			if len(curManifestKey) == 0 {
				if envManifestKey != "" {
					cand.Data[internalauth.SecretKeyManifestHMAC] = []byte(envManifestKey)
				} else {
					h, rErr := internalauth.GenerateRandomHex(32)
					if rErr != nil {
						return rErr
					}
					cand.Data[internalauth.SecretKeyManifestHMAC] = []byte(h)
				}
				needsUpdate = true
			}
			if !bytes.Equal(cand.Data[internalauth.SecretKeyCACert], caPEM) {
				cand.Data[internalauth.SecretKeyCACert] = slices.Clone(caPEM)
				needsUpdate = true
			}
			if !needsUpdate {
				authSec = cand
				return nil
			}
			updatedAuth, err := clientset.CoreV1().Secrets(namespace).Update(ctx, cand, metav1.UpdateOptions{})
			if err != nil {
				return err
			}
			authSec = updatedAuth
			return nil
		}); uErr != nil {
			return tls.Certificate{}, nil, nil, nil, fmt.Errorf("update %s secret: %w", internalauth.InternalAuthSecretName, uErr)
		}
	}

	prestopKey := bytes.TrimSpace(authSec.Data[internalauth.SecretKeyPrestopHMAC])
	manifestKey := bytes.TrimSpace(authSec.Data[internalauth.SecretKeyManifestHMAC])
	if len(manifestKey) == 0 && envManifestKey != "" {
		manifestKey = []byte(envManifestKey)
	}
	return tlsCert, caPEM, slices.Clone(prestopKey), slices.Clone(manifestKey), nil
}

func (c *Controller) setTLSCertificate(cert tls.Certificate, caPEM []byte) {
	if cert.Leaf == nil && len(cert.Certificate) > 0 {
		if leaf, err := x509.ParseCertificate(cert.Certificate[0]); err == nil {
			cert.Leaf = leaf
		}
	}
	certCopy := cert
	c.tlsCertPtr.Store(&certCopy)
	if len(caPEM) > 0 {
		c.caMu.Lock()
		c.caBundlePEM = slices.Clone(caPEM)
		c.caMu.Unlock()
	}
}

func (c *Controller) getWebhookCertificate(*tls.ClientHelloInfo) (*tls.Certificate, error) {
	cert := c.tlsCertPtr.Load()
	if cert == nil {
		return nil, fmt.Errorf("webhook TLS certificate not initialized")
	}
	return cert, nil
}

func (c *Controller) currentCABundle() []byte {
	c.caMu.RLock()
	defer c.caMu.RUnlock()
	return slices.Clone(c.caBundlePEM)
}

func (c *Controller) currentGCSClient() *gcsstore.Client {
	if c == nil {
		return nil
	}
	if ptrClient := c.gcsClientPtr.Load(); ptrClient != nil {
		return ptrClient
	}
	return c.gcsClient
}

func (c *Controller) currentPrestopHMACKey() []byte {
	if c == nil {
		return nil
	}
	if ptrKey := c.prestopKeyPtr.Load(); ptrKey != nil {
		return *ptrKey
	}
	return c.prestopHMACKey
}

func (c *Controller) previousPrestopHMACKey() []byte {
	if c == nil {
		return nil
	}
	if ptrKey := c.prevPrestopKeyPtr.Load(); ptrKey != nil {
		return *ptrKey
	}
	return nil
}

const pass1ReinvocationMaxSkewSec = int64(60)

func (c *Controller) effectivePass1SigningKey() []byte {
	if c == nil {
		return nil
	}
	if k := c.currentPrestopHMACKey(); len(k) > 0 {
		return k
	}
	c.ephemeralPass1KeyOnce.Do(func() {
		if hexKey, err := internalauth.GenerateRandomHex(32); err == nil && hexKey != "" {
			c.ephemeralPass1Key = []byte(hexKey)
		} else {
			sum := sha256.Sum256([]byte(fmt.Sprintf("hibernaut-pass1-fallback-%d", time.Now().UnixNano())))
			c.ephemeralPass1Key = sum[:]
		}
	})
	return c.ephemeralPass1Key
}

func (c *Controller) effectivePass1VerifyKeys() [][]byte {
	if c == nil {
		return nil
	}
	var keys [][]byte
	if cur := c.currentPrestopHMACKey(); len(cur) > 0 {
		keys = append(keys, cur)
	}
	if prev := c.previousPrestopHMACKey(); len(prev) > 0 {
		keys = append(keys, prev)
	}
	if len(keys) == 0 {
		if eph := c.effectivePass1SigningKey(); len(eph) > 0 {
			keys = append(keys, eph)
		}
	}
	return keys
}

func (c *Controller) podNonceAlreadyPersisted(ctx context.Context, ns, podName, nonce string) bool {
	if c == nil || nonce == "" || ns == "" {
		return false
	}
	if c.listersReady() {
		c.informersMu.RLock()
		lister := c.podLister
		synced := c.podInformerSynced
		disownedLister := c.disownedPodLister
		disownedSynced := c.disownedPodInformerSynced
		c.informersMu.RUnlock()
		if lister != nil && synced != nil && synced() {
			if items, err := lister.Pods(ns).List(labels.Everything()); err == nil {
				for _, p := range items {
					if p != nil && p.Annotations != nil && strings.TrimSpace(p.Annotations[internalauth.AnnPrestopNonce]) == nonce {
						return true
					}
				}
				if disownedLister == nil {
					return false
				}
				if disownedSynced != nil && disownedSynced() {
					if dItems, dErr := disownedLister.Pods(ns).List(labels.Everything()); dErr == nil {
						for _, p := range dItems {
							if p != nil && p.Annotations != nil && strings.TrimSpace(p.Annotations[internalauth.AnnPrestopNonce]) == nonce {
								return true
							}
						}
						return false
					}
				}
			}
		}
	}
	kubeClient := c.webhookKubeClient()
	if kubeClient == nil {
		return false
	}
	if cleanName := strings.TrimSpace(podName); cleanName != "" {
		if existing, err := kubeClient.CoreV1().Pods(ns).Get(ctx, cleanName, metav1.GetOptions{}); err == nil && existing != nil && existing.Annotations != nil {
			if strings.TrimSpace(existing.Annotations[internalauth.AnnPrestopNonce]) == nonce {
				return true
			}
		}
	}
	if list, err := kubeClient.CoreV1().Pods(ns).List(ctx, metav1.ListOptions{ResourceVersion: "0"}); err == nil && list != nil {
		for i := range list.Items {
			p := &list.Items[i]
			if p.Annotations != nil && strings.TrimSpace(p.Annotations[internalauth.AnnPrestopNonce]) == nonce {
				return true
			}
		}
	}
	return false
}

func (c *Controller) verifyPass1ReinvocationOnCreate(ctx context.Context, pod *corev1.Pod, ns string) (bool, bool) {
	if c == nil || pod == nil || pod.Annotations == nil {
		return false, false
	}
	if pod.Annotations["hibernaut.gke.io/injected"] != "true" {
		return false, false
	}
	nonce := strings.TrimSpace(pod.Annotations[internalauth.AnnPrestopNonce])
	if nonce == "" {
		return false, false
	}
	cleanNS := cmp.Or(strings.TrimSpace(ns), strings.TrimSpace(pod.Namespace), "default")
	var (
		matchedUnix    int64
		matchedEPOnly  bool
		signatureValid bool
	)
	for _, key := range c.effectivePass1VerifyKeys() {
		if unixSec, epOnly, ok := internalauth.VerifyPass1ReinvocationNonce(key, nonce, cleanNS, pod.Name, pod.GenerateName); ok {
			matchedUnix = unixSec
			matchedEPOnly = epOnly
			signatureValid = true
			break
		}
	}
	if !signatureValid {
		return false, false
	}
	skew := c.now().Unix() - matchedUnix
	if skew < -pass1ReinvocationMaxSkewSec || skew > pass1ReinvocationMaxSkewSec {
		return false, false
	}
	if c.podNonceAlreadyPersisted(ctx, cleanNS, pod.Name, nonce) {
		return false, false
	}
	return true, matchedEPOnly
}

func (c *Controller) hasVerifiedPass1Injection(pod *corev1.Pod) bool {
	if c == nil || pod == nil || pod.Annotations == nil {
		return false
	}
	if pod.Annotations["hibernaut.gke.io/injected"] != "true" {
		return false
	}
	nonce := strings.TrimSpace(pod.Annotations[internalauth.AnnPrestopNonce])
	if nonce == "" {
		return false
	}
	cleanNS := cmp.Or(strings.TrimSpace(pod.Namespace), "default")
	for _, key := range c.effectivePass1VerifyKeys() {
		if _, _, ok := internalauth.VerifyPass1ReinvocationNonce(key, nonce, cleanNS, pod.Name, pod.GenerateName); ok {
			return true
		}
		if pod.GenerateName != "" && pod.Name != "" {
			if _, _, ok := internalauth.VerifyPass1ReinvocationNonce(key, nonce, cleanNS, "", pod.GenerateName); ok {
				return true
			}
		}
	}
	return false
}

func (c *Controller) reloadAuthKeysFromSecret(ctx context.Context) {
	if c == nil || c.clientset == nil {
		return
	}
	ns := cmp.Or(strings.TrimSpace(c.podNamespace), "hibernaut-system")
	sec, secErr := c.clientset.CoreV1().Secrets(ns).Get(ctx, internalauth.InternalAuthSecretName, metav1.GetOptions{})
	if secErr == nil && sec != nil {
		prestopKey := slices.Clone(bytes.TrimSpace(sec.Data[internalauth.SecretKeyPrestopHMAC]))
		if len(prestopKey) > 0 && !bytes.Equal(c.currentPrestopHMACKey(), prestopKey) {
			c.prestopKeyPtr.Store(&prestopKey)
		}
		prevPrestop := slices.Clone(bytes.TrimSpace(sec.Data[internalauth.SecretKeyPreviousPrestopHMAC]))
		c.prevPrestopKeyPtr.Store(&prevPrestop)
	}
	baseGCS := c.currentGCSClient()
	if baseGCS == nil {
		return
	}

	var manifestKey, prevManifestKey []byte
	hasSecretKey := false
	hasExplicitPrev := false
	customSecretConfigured := false
	activeSecretName := internalauth.InternalAuthSecretName
	if customSecName := strings.TrimSpace(os.Getenv("HIBERNAUT_MANIFEST_HMAC_SECRET_NAME")); customSecName != "" {
		customSecretConfigured = true
		activeSecretName = customSecName
		customKeyName := cmp.Or(strings.TrimSpace(os.Getenv("HIBERNAUT_MANIFEST_HMAC_SECRET_KEY")), internalauth.SecretKeyManifestHMAC)
		customPrevKeyName := cmp.Or(strings.TrimSpace(os.Getenv("HIBERNAUT_MANIFEST_HMAC_PREVIOUS_KEY")), internalauth.SecretKeyPreviousManifestHMAC)
		var customSec *corev1.Secret
		var cErr error
		if customSecName == internalauth.InternalAuthSecretName {
			customSec, cErr = sec, secErr
		} else {
			customSec, cErr = c.clientset.CoreV1().Secrets(ns).Get(ctx, customSecName, metav1.GetOptions{})
		}
		if cErr != nil && !apierrors.IsNotFound(cErr) {
			c.log.Info("Warning: failed to reload custom manifest HMAC Secret; keeping existing active HMAC keys",
				"secret", customSecName,
				"namespace", ns,
				"error", cErr.Error(),
			)
			return
		}
		if cErr == nil && customSec != nil {
			cmk, cprev := extractManifestKeysFromSecretData(customSec.Data, customKeyName, customPrevKeyName)
			if len(cmk) > 0 {
				manifestKey = cmk
				prevManifestKey = cprev
				hasSecretKey = true
			}
		}
	} else {
		if secErr != nil && !apierrors.IsNotFound(secErr) {
			return
		}
		if secErr == nil && sec != nil {
			manifestKey, prevManifestKey = extractManifestKeysFromSecretData(
				sec.Data,
				internalauth.SecretKeyManifestHMAC,
				internalauth.SecretKeyPreviousManifestHMAC,
			)
			hasSecretKey = len(manifestKey) > 0
			_, hasExplicitPrev = sec.Data[internalauth.SecretKeyPreviousManifestHMAC]
			if !hasExplicitPrev {
				_, hasExplicitPrev = sec.Data["previous-hmac-key"]
			}
		}
	}

	// Live Kubernetes Secret key material takes precedence over static
	// startup env vars; use startup env vars only as bootstrap fallback when the Secret
	// is absent or has no configured key material.
	envKey := strings.TrimSpace(os.Getenv("HIBERNAUT_MANIFEST_HMAC_KEY"))
	if !hasSecretKey {
		if envKey != "" {
			manifestKey = []byte(envKey)
		}
		if len(prevManifestKey) == 0 {
			if envPrev := strings.TrimSpace(os.Getenv("HIBERNAUT_PREVIOUS_MANIFEST_HMAC_KEY")); envPrev != "" {
				prevManifestKey = []byte(envPrev)
			}
		}
	} else if !customSecretConfigured && !hasExplicitPrev && len(prevManifestKey) == 0 && envKey != "" && bytes.Equal(manifestKey, []byte(envKey)) {
		if envPrev := strings.TrimSpace(os.Getenv("HIBERNAUT_PREVIOUS_MANIFEST_HMAC_KEY")); envPrev != "" {
			prevManifestKey = []byte(envPrev)
		}
	}

	reqSigned := resolveRequireManifestHMAC()
	if !bytes.Equal(baseGCS.ManifestHMACKey, manifestKey) ||
		!bytes.Equal(baseGCS.PreviousManifestHMACKey, prevManifestKey) ||
		baseGCS.RequireSignedManifests != reqSigned {
		updated := cloneGCSClientForReload(baseGCS)
		updated.SetManifestHMACKeys(manifestKey, prevManifestKey, reqSigned)
		c.gcsClientPtr.Store(updated)
		c.log.Info("Hot-reloaded rotated HMAC keys from Secret", "secret", activeSecretName)
	}
}

func cloneGCSClientForReload(base *gcsstore.Client) *gcsstore.Client {
	if base == nil {
		return nil
	}
	return base.WithOptions(base.Bucket, !base.LiveTailEnabled).WithOptions(base.Bucket, base.LiveTailEnabled)
}

func (c *Controller) reloadTLSFromSecret(ctx context.Context) {
	if c == nil || c.clientset == nil {
		return
	}
	ns := cmp.Or(strings.TrimSpace(c.podNamespace), "hibernaut-system")
	sec, err := c.clientset.CoreV1().Secrets(ns).Get(ctx, internalauth.WebhookTLSSecretName, metav1.GetOptions{})
	if err != nil || sec == nil {
		return
	}
	certBytes := sec.Data[internalauth.SecretKeyTLSCert]
	keyBytes := sec.Data[internalauth.SecretKeyTLSKey]
	if len(certBytes) == 0 || len(keyBytes) == 0 {
		return
	}
	pair, err := tls.X509KeyPair(certBytes, keyBytes)
	if err != nil || len(pair.Certificate) == 0 {
		return
	}
	if cur := c.tlsCertPtr.Load(); cur != nil && len(cur.Certificate) > 0 && bytes.Equal(cur.Certificate[0], pair.Certificate[0]) {
		return
	}
	caPEM := sec.Data[internalauth.SecretKeyCACert]
	if len(caPEM) == 0 {
		caPEM = certBytes
	}
	c.setTLSCertificate(pair, caPEM)
	c.log.Info("Hot-reloaded rotated controller TLS certificate from Secret", "secret", internalauth.WebhookTLSSecretName)
}

// maybeRotateControllerTLS rotates the shared webhook TLS certificate when fewer than
// 30 days remain before expiry while preserving the previous unexpired CA certificate in
// ca.crt so kube-apiserver and hibernaut-agent clients experience zero downtime.
func (c *Controller) maybeRotateControllerTLS(ctx context.Context, svcName string) ([]byte, error) {
	if c == nil || c.clientset == nil {
		return c.currentCABundle(), nil
	}
	now := c.now()
	cur := c.tlsCertPtr.Load()
	if cur != nil && cur.Leaf == nil && len(cur.Certificate) > 0 {
		if leaf, err := x509.ParseCertificate(cur.Certificate[0]); err == nil {
			updated := *cur
			updated.Leaf = leaf
			c.tlsCertPtr.Store(&updated)
			cur = &updated
		}
	}
	if cur != nil && cur.Leaf != nil && cur.Leaf.NotAfter.Sub(now) >= tlsRotateBeforeExpiry {
		return c.currentCABundle(), nil
	}

	ns := cmp.Or(strings.TrimSpace(c.podNamespace), "hibernaut-system")
	svcName = cmp.Or(strings.TrimSpace(svcName), strings.TrimSpace(c.webhookSvcName), "hibernaut-controller")

	existingTLS, err := c.clientset.CoreV1().Secrets(ns).Get(ctx, internalauth.WebhookTLSSecretName, metav1.GetOptions{})
	if err != nil && !apierrors.IsNotFound(err) {
		return c.currentCABundle(), err
	}

	var prevCA []byte
	if curCA := c.currentCABundle(); len(curCA) > 0 {
		prevCA = append(prevCA, curCA...)
	}
	if existingTLS != nil {
		if pair, valid := parseCertKeyPairWithExpiryCheckAt(
			existingTLS.Data[internalauth.SecretKeyTLSCert],
			existingTLS.Data[internalauth.SecretKeyTLSKey],
			tlsRotateBeforeExpiry,
			now,
		); valid {
			merged := mergeActiveCACertificatesPEM(existingTLS.Data[internalauth.SecretKeyCACert], existingTLS.Data[internalauth.SecretKeyTLSCert], now)
			c.setTLSCertificate(pair, merged)
			_ = c.syncInternalAuthCABundle(ctx, ns, merged)
			_ = c.patchWebhookCABundle(ctx, merged)
			return merged, nil
		}
		prevCA = append(prevCA, existingTLS.Data[internalauth.SecretKeyCACert]...)
		prevCA = append(prevCA, existingTLS.Data[internalauth.SecretKeyTLSCert]...)
	}

	newCertPEM, newKeyPEM, genErr := generateWebhookTLSPEMAt(svcName, ns, now)
	if genErr != nil {
		return c.currentCABundle(), genErr
	}
	pair, pErr := tls.X509KeyPair(newCertPEM, newKeyPEM)
	if pErr != nil {
		return c.currentCABundle(), pErr
	}
	mergedCA := mergeActiveCACertificatesPEM(prevCA, newCertPEM, now)

	// Publish the overlapping CA bundle (previous + new) to trust stores BEFORE switching
	// the live serving certificate so in-flight TLS clients verify both old and new leaves.
	_ = c.syncInternalAuthCABundle(ctx, ns, mergedCA)
	_ = c.patchWebhookCABundle(ctx, mergedCA)

	secData := map[string][]byte{
		internalauth.SecretKeyTLSCert: newCertPEM,
		internalauth.SecretKeyTLSKey:  newKeyPEM,
		internalauth.SecretKeyCACert:  mergedCA,
	}
	if existingTLS == nil {
		_, err = c.clientset.CoreV1().Secrets(ns).Create(ctx, &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{
				Name:      internalauth.WebhookTLSSecretName,
				Namespace: ns,
			},
			Type: corev1.SecretTypeTLS,
			Data: secData,
		}, metav1.CreateOptions{})
	} else {
		tlsCopy := existingTLS.DeepCopy()
		tlsCopy.Data = secData
		_, err = c.clientset.CoreV1().Secrets(ns).Update(ctx, tlsCopy, metav1.UpdateOptions{})
	}
	if err != nil {
		return c.currentCABundle(), err
	}

	c.setTLSCertificate(pair, mergedCA)
	c.log.Info("Rotated controller webhook TLS certificate with zero-downtime CA bundle overlap",
		"service", svcName,
		"namespace", ns,
	)
	return mergedCA, nil
}

func (c *Controller) syncInternalAuthCABundle(ctx context.Context, namespace string, caPEM []byte) error {
	if c == nil || c.clientset == nil || len(caPEM) == 0 {
		return nil
	}
	for attempt := 0; attempt < 3; attempt++ {
		authSec, err := c.clientset.CoreV1().Secrets(namespace).Get(ctx, internalauth.InternalAuthSecretName, metav1.GetOptions{})
		if err != nil {
			if apierrors.IsNotFound(err) {
				return nil
			}
			return err
		}
		if bytes.Equal(authSec.Data[internalauth.SecretKeyCACert], caPEM) {
			return nil
		}
		secCopy := authSec.DeepCopy()
		if secCopy.Data == nil {
			secCopy.Data = make(map[string][]byte)
		}
		secCopy.Data[internalauth.SecretKeyCACert] = slices.Clone(caPEM)
		if _, uErr := c.clientset.CoreV1().Secrets(namespace).Update(ctx, secCopy, metav1.UpdateOptions{}); uErr == nil {
			return nil
		} else if !apierrors.IsConflict(uErr) {
			return uErr
		}
	}
	return nil
}

func (c *Controller) startLeaderElectedReconciler(ctx context.Context, identity string, caPEM []byte) {
	c.leaderElectionEnabled.Store(true)
	// Start read-only parent workload tombstone informers on ALL controller
	// replicas (including standby replicas before winning leader election) so standby
	// replicas already hold completedWorkloads tombstones upon leader failover.
	c.startStandbyParentTombstoneInformers(ctx)
	if len(caPEM) > 0 && len(c.currentCABundle()) == 0 {
		c.caMu.Lock()
		if len(c.caBundlePEM) == 0 {
			c.caBundlePEM = slices.Clone(caPEM)
		}
		c.caMu.Unlock()
	}
	ns := cmp.Or(strings.TrimSpace(c.podNamespace), "hibernaut-system")
	if strings.TrimSpace(identity) == "" {
		host, _ := os.Hostname()
		rnd, _ := internalauth.GenerateRandomHex(4)
		identity = cmp.Or(strings.TrimSpace(host), "hibernaut-controller") + "-" + rnd
	}
	lock := &resourcelock.LeaseLock{
		LeaseMeta: metav1.ObjectMeta{
			Name:      leaderElectionLeaseName,
			Namespace: ns,
		},
		Client: c.clientset.CoordinationV1(),
		LockConfig: resourcelock.ResourceLockConfig{
			Identity: identity,
		},
	}

	for {
		if ctx.Err() != nil {
			return
		}
		leaderelection.RunOrDie(ctx, leaderelection.LeaderElectionConfig{
			Lock:            lock,
			ReleaseOnCancel: true,
			LeaseDuration:   15 * time.Second,
			RenewDeadline:   10 * time.Second,
			RetryPeriod:     2 * time.Second,
			Callbacks: leaderelection.LeaderCallbacks{
				OnStartedLeading: func(leadCtx context.Context) {
					// Wait for any finishing reconcile pass from a previous leader term in this
					// process to exit before mutating shared controller state or informers.
					c.passMu.Lock()
					c.passMu.Unlock()
					if leadCtx.Err() != nil {
						return
					}
					c.isLeader.Store(true)
					term := c.leaderTerm.Add(1)
					c.orphanRefSnap.Store(nil)
					c.resetOrphanSweeperState()
					c.resetCPUStartupTaintState()
					c.disabledStockoutHoldCleaned.Store(false)
					c.invalidateStockoutHoldIdleScan()
					idCopy := identity
					c.currentLeaderID.Store(&idCopy)
					c.log.Info("Acquired controller leader lease", "identity", identity, "lease", leaderElectionLeaseName, "leaderTerm", term)
					activeCA, _ := c.maybeRotateControllerTLS(leadCtx, c.webhookSvcName)
					if len(activeCA) == 0 {
						activeCA = c.currentCABundle()
					}
					if len(activeCA) == 0 {
						activeCA = caPEM
					}
					_ = c.patchWebhookCABundle(leadCtx, activeCA)
					c.startLeaderInformers(leadCtx)
					c.adoptRunningInjectedPods(leadCtx)
					go c.runOrphanSweeper(leadCtx, term)
					defer func() {
						if !c.isLeader.Load() || c.leaderTerm.Load() != term {
							metrics.Default().ClearLastSnapshotAges()
						}
					}()
					c.reconcileLoop(leadCtx, activeCA)
				},
				OnStoppedLeading: func() {
					c.isLeader.Store(false)
					c.leaderTerm.Add(1)
					c.orphanRefSnap.Store(nil)
					metrics.Default().ClearLastSnapshotAges()
					c.log.Info("Lost controller leader lease; standing by as webhook replica", "identity", identity)
				},
				OnNewLeader: func(currentID string) {
					idCopy := strings.TrimSpace(currentID)
					c.currentLeaderID.Store(&idCopy)
					if currentID != identity {
						c.log.Info("Observed active controller leader", "leader", currentID)
					}
				},
			},
		})
		select {
		case <-ctx.Done():
			return
		case <-time.After(2 * time.Second):
		}
	}
}

// adoptRunningInjectedPods scans already-running pods carrying hibernaut.gke.io/injected=true
// on leader startup (rolling upgrade continuity) and ensures companion Hibernaut CRs exist.
func (c *Controller) adoptRunningInjectedPods(ctx context.Context) {
	if c.clientset == nil || c.dynClient == nil {
		return
	}
	pods, err := c.listEnabledPodsClusterWideReadOnly(ctx)
	if err != nil {
		return
	}
	adopted := 0
	for _, p := range pods {
		if p == nil || p.DeletionTimestamp != nil || p.Status.Phase != corev1.PodRunning {
			continue
		}
		if p.Annotations["hibernaut.gke.io/injected"] != "true" || p.Annotations["hibernaut.gke.io/disowned-on-preemption"] == "true" {
			continue
		}
		target, ok, _, _, _ := c.resolvePodTargetDetailed(ctx, p)
		if !ok {
			continue
		}
		if _, err := c.ensureHibernautFromPod(ctx, target, p.DeepCopy(), false); err == nil {
			adopted++
		}
	}
	if adopted > 0 {
		c.log.Info("Adopted running Hibernaut-injected pods across controller upgrade", "count", adopted)
	}
}

func isProtectedSystemNamespace(ns string) bool {
	ns = strings.TrimSpace(ns)
	return ns == "kube-system" || ns == "kube-public" || ns == "kube-node-lease" ||
		ns == "hibernaut-system" || strings.HasPrefix(ns, "gke-managed-")
}

func (c *Controller) isProtectedNamespace(ns string) bool {
	ns = strings.TrimSpace(ns)
	if isProtectedSystemNamespace(ns) {
		return true
	}
	if c != nil {
		if ctrlNS := strings.TrimSpace(c.podNamespace); ctrlNS != "" && ns == ctrlNS {
			return true
		}
	}
	return false
}

func isHibernautManagedPod(pod *corev1.Pod) bool {
	if pod == nil {
		return false
	}
	if pod.Annotations != nil && pod.Annotations[workload.AnnotationBypassed] == "true" {
		return false
	}
	if pod.Labels[labelEnabled] == "true" || pod.Labels[workload.LabelMigration] != "" {
		return true
	}
	if pod.Annotations["hibernaut.gke.io/injected"] == "true" ||
		pod.Annotations["hibernaut.gke.io/migration-name"] != "" ||
		pod.Annotations[workload.LabelMigration] != "" {
		return true
	}
	return false
}

func isPodDisowned(pod *corev1.Pod) bool {
	if pod == nil || pod.Annotations == nil {
		return false
	}
	return pod.Annotations[workload.AnnotationDisownedOnPreemption] == "true" ||
		strings.TrimSpace(pod.Annotations[workload.AnnotationDisownedReason]) != ""
}

func (c *Controller) validateCallerIdentityAndNode(gotUser string, boundNodes []string, reqNodeName string) (string, error) {
	ctrlNS := cmp.Or(strings.TrimSpace(c.podNamespace), "hibernaut-system")
	agentSA := cmp.Or(strings.TrimSpace(c.agentServiceAccount), "hibernaut-agent-sa")
	expectedUser := fmt.Sprintf("system:serviceaccount:%s:%s", ctrlNS, agentSA)
	legacyUser := fmt.Sprintf("system:serviceaccount:%s:hibernaut-sa", ctrlNS)
	if gotUser != expectedUser && !(c.allowLegacyAgentSA && gotUser == legacyUser) {
		return "", fmt.Errorf("unauthorized serviceaccount %q (expected %q)", gotUser, expectedUser)
	}
	if len(boundNodes) == 0 {
		return "", fmt.Errorf("caller token missing bound authentication.kubernetes.io/node-name claim")
	}
	if !slices.Contains(boundNodes, reqNodeName) {
		return "", fmt.Errorf("node ownership violation: token bound to %v cannot act on node %q", boundNodes, reqNodeName)
	}
	return reqNodeName, nil
}

// verifyAgentCallerNode validates the caller's bound Kubernetes ServiceAccount JWT via
// authentication.k8s.io/v1 TokenReview (with a 30s bounded SHA-256 cache for authenticated
// tokens) and enforces that:
//  1. The caller is system:serviceaccount:<controllerNS>:<agentSAName>, AND
//  2. The bound pod token's authentication.kubernetes.io/node-name claim matches reqNodeName.
func (c *Controller) verifyAgentCallerNode(ctx context.Context, bearerToken, reqNodeName string) (string, error) {
	bearerToken = strings.TrimSpace(bearerToken)
	reqNodeName = strings.TrimSpace(reqNodeName)
	if bearerToken == "" {
		return "", fmt.Errorf("missing bearer token")
	}
	if reqNodeName == "" {
		return "", fmt.Errorf("missing nodeName in agent action request")
	}
	kubeClient := c.webhookKubeClient()
	if kubeClient == nil {
		return "", fmt.Errorf("kubernetes client unavailable")
	}

	tokenDigest := sha256.Sum256([]byte(bearerToken))
	now := c.now()
	c.tokenReviewMu.Lock()
	if c.tokenReviewCache != nil {
		if cached, ok := c.tokenReviewCache[tokenDigest]; ok {
			if now.Before(cached.expiresAt) {
				user := cached.username
				nodes := cached.boundNodes
				c.tokenReviewMu.Unlock()
				return c.validateCallerIdentityAndNode(user, nodes, reqNodeName)
			}
			delete(c.tokenReviewCache, tokenDigest)
		}
	}
	c.tokenReviewMu.Unlock()

	tr, err := kubeClient.AuthenticationV1().TokenReviews().Create(ctx, &authenticationv1.TokenReview{
		Spec: authenticationv1.TokenReviewSpec{
			Token: bearerToken,
		},
	}, metav1.CreateOptions{})
	if err != nil {
		return "", fmt.Errorf("TokenReview RPC failed: %w", err)
	}
	if !tr.Status.Authenticated {
		return "", fmt.Errorf("caller token is not authenticated (%s)", tr.Status.Error)
	}

	gotUser := strings.TrimSpace(tr.Status.User.Username)
	boundNodes := slices.Clone(tr.Status.User.Extra["authentication.kubernetes.io/node-name"])

	c.tokenReviewMu.Lock()
	if c.tokenReviewCache == nil {
		c.tokenReviewCache = make(map[[32]byte]cachedTokenReviewEntry)
	}
	if len(c.tokenReviewCache) >= maxTokenReviewCacheEntries {
		for k, v := range c.tokenReviewCache {
			if !now.Before(v.expiresAt) {
				delete(c.tokenReviewCache, k)
			}
		}
		if len(c.tokenReviewCache) >= maxTokenReviewCacheEntries {
			clear(c.tokenReviewCache)
		}
	}
	c.tokenReviewCache[tokenDigest] = cachedTokenReviewEntry{
		username:   gotUser,
		boundNodes: boundNodes,
		expiresAt:  now.Add(tokenReviewCacheTTL),
	}
	c.tokenReviewMu.Unlock()

	return c.validateCallerIdentityAndNode(gotUser, boundNodes, reqNodeName)
}

var (
	jwtSecretPattern      = regexp.MustCompile(`\beyJ[A-Za-z0-9_-]{6,}\.[A-Za-z0-9_-]{6,}(?:\.[A-Za-z0-9_-]*)?`)
	bearerSecretPattern   = regexp.MustCompile(`(?i)\bbearer\s+[A-Za-z0-9._~+/=-]{4,}`)
	kvSecretLogPattern    = regexp.MustCompile(`(?i)\b(token|secret|hmac|signature|authorization|password|access_token|id_token|apikey|api_key)\s*([:=])\s*("[^"]*"|'[^']*'|\S+)`)
	gcpAccessTokenPattern = regexp.MustCompile(`\bya29\.[A-Za-z0-9._-]{8,}`)
)

// redactSecretsForLog scrubs bearer tokens, JWTs, OAuth2 access tokens, and key/value secret
// pairs before writing /internal/agent-action denial details to controller logs.
func redactSecretsForLog(msg string) string {
	s := strings.TrimSpace(msg)
	if s == "" {
		return ""
	}
	s = jwtSecretPattern.ReplaceAllString(s, "[REDACTED_JWT]")
	s = gcpAccessTokenPattern.ReplaceAllString(s, "[REDACTED_TOKEN]")
	s = bearerSecretPattern.ReplaceAllString(s, "Bearer [REDACTED]")
	s = kvSecretLogPattern.ReplaceAllString(s, "$1$2[REDACTED]")
	return s
}

func boundedAgentActionMetricLabel(action string) string {
	switch strings.TrimSpace(action) {
	case internalauth.ActionCordonNode,
		internalauth.ActionUncordonNode,
		internalauth.ActionDisownPod,
		internalauth.ActionDisownAndDeletePod,
		internalauth.ActionDeleteFixedIdentityPod,
		internalauth.ActionMarkPodRestoreDone,
		internalauth.ActionClearPodRestoreDone,
		internalauth.ActionMarkPodColdRestarted,
		internalauth.ActionClearHibernautAnnotations,
		internalauth.ActionClaimRestoreTarget,
		internalauth.ActionCheckPoolKernelDriverCompat,
		internalauth.ActionReportNodeGPUDriver,
		internalauth.ActionRecordSnapshotGC,
		internalauth.ActionGangCutRequest,
		internalauth.ActionGangReport,
		internalauth.ActionMintWIToken,
		workload.ActionAcquireRestoreSlot,
		workload.ActionReleaseRestoreSlot:
		return strings.TrimSpace(action)
	case "AcquireRestoreSlot":
		return workload.ActionAcquireRestoreSlot
	case "ReleaseRestoreSlot":
		return workload.ActionReleaseRestoreSlot
	default:
		return "unknown"
	}
}

const (
	agentActionDenyHeader        = "X-Hibernaut-Deny-Reason"
	agentActionDenyAuthFailed    = "auth_failed"
	agentActionDenyFenced        = "fenced"
	agentActionDenyNodeScope     = "node_scope"
	agentActionDenySnapshotScope = "snapshot_scope"
	agentActionDenyInvalidReq    = "invalid_request"
	agentActionDenyPolicy        = "policy"
)

type agentActionDenial struct {
	Reason string
	Msg    string
}

func (d *agentActionDenial) Error() string {
	if d == nil {
		return ""
	}
	return d.Msg
}

func newAgentActionDenial(reason, format string, args ...any) error {
	return &agentActionDenial{
		Reason: normalizeAgentActionDenyReason(reason),
		Msg:    fmt.Sprintf(format, args...),
	}
}

func normalizeAgentActionDenyReason(raw string) string {
	switch strings.TrimSpace(raw) {
	case agentActionDenyAuthFailed,
		agentActionDenyFenced,
		agentActionDenyNodeScope,
		agentActionDenySnapshotScope,
		agentActionDenyInvalidReq,
		agentActionDenyPolicy:
		return strings.TrimSpace(raw)
	default:
		return agentActionDenyPolicy
	}
}

func isAgentActionForbiddenError(err error) bool {
	if err == nil {
		return false
	}
	var denial *agentActionDenial
	return errors.As(err, &denial)
}

func classifyAgentActionForbiddenReason(isAuthErr bool, err error, forwardedReason string) string {
	if isAuthErr {
		return agentActionDenyAuthFailed
	}
	if trimmed := strings.TrimSpace(forwardedReason); trimmed != "" {
		return normalizeAgentActionDenyReason(trimmed)
	}
	var denial *agentActionDenial
	if errors.As(err, &denial) && denial != nil {
		return normalizeAgentActionDenyReason(denial.Reason)
	}
	return agentActionDenyPolicy
}

const maxUntrustedAgentActionLogFieldLen = 253

// sanitizeUntrustedLogField scrubs secrets, strips ASCII control characters (preventing log
// injection), and bounds free-form request fields to <= 253 bytes before logging.
func sanitizeUntrustedLogField(raw string) string {
	s := redactSecretsForLog(raw)
	if s == "" {
		return ""
	}
	var b strings.Builder
	b.Grow(min(len(s), maxUntrustedAgentActionLogFieldLen))
	for _, r := range s {
		if r < 0x20 || r == 0x7f {
			r = ' '
		}
		if b.Len()+utf8.RuneLen(r) > maxUntrustedAgentActionLogFieldLen {
			break
		}
		b.WriteRune(r)
	}
	return strings.TrimSpace(b.String())
}

func (c *Controller) recordAndLogAgentActionForbidden(
	action, reasonCat, verifiedNode, requestedNode, ns, podName, hibernautName, errMsg string,
	leaderForwarded bool,
) {
	boundedAction := boundedAgentActionMetricLabel(action)
	// Skip duplicate standby Prometheus counter increment on leader-forwarded 403s because
	// the leader already incremented hibernaut_agent_action_forbidden_total with the real reason.
	if !leaderForwarded {
		metrics.RecordAgentActionForbidden(boundedAction, reasonCat)
	}
	if c != nil {
		c.log.Info("Denied /internal/agent-action request with HTTP 403",
			"action", boundedAction,
			"reason", reasonCat,
			"leaderForwarded", leaderForwarded,
			"verifiedNode", sanitizeUntrustedLogField(verifiedNode),
			"requestedNode", sanitizeUntrustedLogField(requestedNode),
			"namespace", sanitizeUntrustedLogField(ns),
			"pod", sanitizeUntrustedLogField(podName),
			"hibernaut", sanitizeUntrustedLogField(hibernautName),
			"detail", sanitizeUntrustedLogField(errMsg),
		)
	}
}

func writeAgentActionJSON(w http.ResponseWriter, statusCode int, resp any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(statusCode)
	_ = json.NewEncoder(w).Encode(resp)
}

func (c *Controller) handleAgentAction(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeAgentActionJSON(w, http.StatusMethodNotAllowed, internalauth.AgentActionResponse{Error: "method not allowed"})
		return
	}
	authHdr := strings.TrimSpace(r.Header.Get("Authorization"))
	if !strings.HasPrefix(authHdr, "Bearer ") {
		writeAgentActionJSON(w, http.StatusUnauthorized, internalauth.AgentActionResponse{Error: "missing Authorization Bearer token"})
		return
	}
	bearer := strings.TrimSpace(strings.TrimPrefix(authHdr, "Bearer "))

	r.Body = http.MaxBytesReader(w, r.Body, 64<<10)
	body, err := io.ReadAll(r.Body)
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			writeAgentActionJSON(w, http.StatusRequestEntityTooLarge, internalauth.AgentActionResponse{Error: "request body too large"})
			return
		}
		writeAgentActionJSON(w, http.StatusBadRequest, internalauth.AgentActionResponse{Error: "invalid request body"})
		return
	}
	var req internalauth.AgentActionRequest
	if err := json.Unmarshal(body, &req); err != nil {
		writeAgentActionJSON(w, http.StatusBadRequest, internalauth.AgentActionResponse{Error: "malformed JSON payload"})
		return
	}

	verifiedNode, authErr := c.verifyAgentCallerNode(r.Context(), bearer, req.NodeName)
	if authErr != nil {
		reasonCat := classifyAgentActionForbiddenReason(true, authErr, "")
		w.Header().Set(agentActionDenyHeader, reasonCat)
		c.recordAndLogAgentActionForbidden(req.Action, reasonCat, "", req.NodeName, req.PodNamespace, req.PodName, req.HibernautName, authErr.Error(), false)
		writeAgentActionJSON(w, http.StatusForbidden, internalauth.AgentActionResponse{Error: authErr.Error()})
		return
	}

	writeErrorResp := func(code int, resp any, err error, errMsg, forwardedReason string, leaderForwarded bool) {
		if code == http.StatusForbidden {
			reasonCat := classifyAgentActionForbiddenReason(false, err, forwardedReason)
			w.Header().Set(agentActionDenyHeader, reasonCat)
			c.recordAndLogAgentActionForbidden(req.Action, reasonCat, verifiedNode, req.NodeName, req.PodNamespace, req.PodName, req.HibernautName, errMsg, leaderForwarded)
		}
		writeAgentActionJSON(w, code, resp)
	}

	ctx := r.Context()
	switch req.Action {
	case internalauth.ActionCordonNode:
		if err := c.cordonNodeScoped(ctx, verifiedNode, req.Preempting); err != nil {
			writeErrorResp(http.StatusInternalServerError, internalauth.AgentActionResponse{Error: err.Error()}, err, err.Error(), "", false)
			return
		}
		writeAgentActionJSON(w, http.StatusOK, internalauth.AgentActionResponse{OK: true})

	case internalauth.ActionUncordonNode:
		if err := c.uncordonNodeScoped(ctx, verifiedNode); err != nil {
			writeErrorResp(http.StatusInternalServerError, internalauth.AgentActionResponse{Error: err.Error()}, err, err.Error(), "", false)
			return
		}
		writeAgentActionJSON(w, http.StatusOK, internalauth.AgentActionResponse{OK: true})

	case internalauth.ActionDisownPod, internalauth.ActionDisownAndDeletePod:
		skipped, err := c.disownPodScoped(ctx, verifiedNode, req.PodNamespace, req.PodName, req.ExpectedPodUID, req.Action == internalauth.ActionDisownAndDeletePod)
		if err != nil {
			code := http.StatusInternalServerError
			if isAgentActionForbiddenError(err) {
				code = http.StatusForbidden
			}
			writeErrorResp(code, internalauth.AgentActionResponse{Error: err.Error()}, err, err.Error(), "", false)
			return
		}
		writeAgentActionJSON(w, http.StatusOK, internalauth.AgentActionResponse{OK: true, Skipped: skipped})

	case internalauth.ActionDeleteFixedIdentityPod:
		skipped, err := c.deleteFixedIdentityPodScoped(ctx, verifiedNode, req.PodNamespace, req.PodName, req.ExpectedPodUID)
		if err != nil {
			code := http.StatusInternalServerError
			if isAgentActionForbiddenError(err) {
				code = http.StatusForbidden
			}
			writeErrorResp(code, internalauth.AgentActionResponse{Error: err.Error()}, err, err.Error(), "", false)
			return
		}
		writeAgentActionJSON(w, http.StatusOK, internalauth.AgentActionResponse{OK: true, Skipped: skipped})

	case internalauth.ActionMarkPodRestoreDone, internalauth.ActionClearPodRestoreDone, internalauth.ActionMarkPodColdRestarted:
		setAnns := map[string]string{}
		var delKeys []string
		var restoredCID string
		switch req.Action {
		case internalauth.ActionMarkPodRestoreDone:
			snap := strings.TrimSpace(req.SnapshotID)
			if snap != "" && !gcsstore.IsValidSnapshotID(snap) {
				writeAgentActionJSON(w, http.StatusBadRequest, internalauth.AgentActionResponse{Error: fmt.Sprintf("invalid snapshotID %q", snap)})
				return
			}
			if rawCID := strings.TrimSpace(req.RestoredContainerID); rawCID != "" {
				if !workload.IsValidRestoredContainerID(rawCID) {
					writeAgentActionJSON(w, http.StatusBadRequest, internalauth.AgentActionResponse{Error: fmt.Sprintf("invalid restoredContainerId %q", rawCID)})
					return
				}
				restoredCID = workload.StripContainerIDScheme(rawCID)
			}
			setAnns["hibernaut.gke.io/restored"] = "true"
			setAnns[workload.AnnotationRestoredAt] = c.now().UTC().Format(time.RFC3339Nano)
			if snap != "" {
				setAnns[annRestoreFrom] = snap
			}
		case internalauth.ActionClearPodRestoreDone:
			delKeys = []string{"hibernaut.gke.io/restored", workload.AnnotationRestoredAt, workload.AnnotationRestoredContainer}
		default:
			delKeys = []string{annRestoreFrom, "hibernaut.gke.io/restored", workload.AnnotationRestoredAt, workload.AnnotationRestoredContainer}
			setAnns["hibernaut.gke.io/cold-restarted"] = "true"
			setAnns["hibernaut.gke.io/cold-restart-reason"] = cmp.Or(strings.TrimSpace(req.Reason), strings.TrimSpace(req.SnapshotID), "step-0")
		}
		skipped, err := c.patchPodAnnotationsScopedWithRestoredCID(ctx, verifiedNode, req.Action, req.PodNamespace, req.PodName, req.ExpectedPodUID, setAnns, delKeys, restoredCID)
		if err != nil {
			code := http.StatusInternalServerError
			if isAgentActionForbiddenError(err) {
				code = http.StatusForbidden
			}
			writeErrorResp(code, internalauth.AgentActionResponse{Error: err.Error()}, err, err.Error(), "", false)
			return
		}
		writeAgentActionJSON(w, http.StatusOK, internalauth.AgentActionResponse{OK: true, Skipped: skipped})

	case internalauth.ActionClearHibernautAnnotations:
		if err := c.clearHibernautTriggerAnnotationsScoped(ctx, verifiedNode, req.PodNamespace, req.HibernautName, req.AnnotationKeys); err != nil {
			code := http.StatusInternalServerError
			if isAgentActionForbiddenError(err) {
				code = http.StatusForbidden
			}
			writeErrorResp(code, internalauth.AgentActionResponse{Error: err.Error()}, err, err.Error(), "", false)
			return
		}
		writeAgentActionJSON(w, http.StatusOK, internalauth.AgentActionResponse{OK: true})

	case internalauth.ActionClaimRestoreTarget:
		skipped, err := c.claimRestoreTargetScoped(ctx, verifiedNode, req.PodNamespace, req.PodName, req.ExpectedPodUID, req.HibernautName)
		if err != nil {
			code := http.StatusInternalServerError
			if isAgentActionForbiddenError(err) {
				code = http.StatusForbidden
			}
			writeErrorResp(code, internalauth.AgentActionResponse{Error: err.Error()}, err, err.Error(), "", false)
			return
		}
		writeAgentActionJSON(w, http.StatusOK, internalauth.AgentActionResponse{OK: true, Skipped: skipped})

	case internalauth.ActionCheckPoolKernelDriverCompat:
		allMismatch, err := c.checkPoolKernelDriverCompatScoped(ctx, verifiedNode, req)
		if err != nil {
			code := http.StatusInternalServerError
			if isAgentActionForbiddenError(err) {
				code = http.StatusForbidden
			}
			writeErrorResp(code, internalauth.AgentActionResponse{Error: err.Error()}, err, err.Error(), "", false)
			return
		}
		writeAgentActionJSON(w, http.StatusOK, internalauth.AgentActionResponse{OK: true, AllNodesMismatch: allMismatch})

	case internalauth.ActionReportNodeGPUDriver:
		if err := c.reportNodeGPUDriverScoped(ctx, verifiedNode, req.CallerNodeDriver); err != nil {
			code := http.StatusInternalServerError
			if strings.Contains(err.Error(), "invalid") {
				code = http.StatusBadRequest
			} else if isAgentActionForbiddenError(err) {
				code = http.StatusForbidden
			}
			writeErrorResp(code, internalauth.AgentActionResponse{Error: err.Error()}, err, err.Error(), "", false)
			return
		}
		writeAgentActionJSON(w, http.StatusOK, internalauth.AgentActionResponse{OK: true})

	case internalauth.ActionRecordSnapshotGC:
		skipped, err := c.recordSnapshotGCScoped(ctx, verifiedNode, req)
		if err != nil {
			code := http.StatusInternalServerError
			if strings.Contains(err.Error(), "invalid") || strings.Contains(err.Error(), "missing") {
				code = http.StatusBadRequest
			} else if isAgentActionForbiddenError(err) {
				code = http.StatusForbidden
			}
			writeErrorResp(code, internalauth.AgentActionResponse{Error: err.Error()}, err, err.Error(), "", false)
			return
		}
		writeAgentActionJSON(w, http.StatusOK, internalauth.AgentActionResponse{OK: true, Applied: true, Skipped: skipped})

	case workload.ActionAcquireRestoreSlot, "AcquireRestoreSlot":
		if c.leaderElectionEnabled.Load() && !c.isLeader.Load() && r.Header.Get("X-Hibernaut-Leader-Forwarded") == "" {
			if fwdResp, fwdCode, fwdDenyReason, ok := c.forwardRestoreSlotToLeader(ctx, bearer, body); ok {
				writeErrorResp(fwdCode, fwdResp, nil, fwdResp.Error, fwdDenyReason, true)
				return
			}
			// Fail closed instead of granting split-brain standby slots when leader forwarding fails.
			writeAgentActionJSON(w, http.StatusOK, workload.RestoreSlotResponse{
				AgentActionResponse: internalauth.AgentActionResponse{OK: true},
				Granted:             false,
				RetryAfterMs:        1000,
				WaveActive:          true,
				BudgetGbps:          c.effectiveRegionalBudgetGbps(),
			})
			return
		}
		var slotReq workload.RestoreSlotRequest
		if err := json.Unmarshal(body, &slotReq); err != nil {
			writeAgentActionJSON(w, http.StatusBadRequest, internalauth.AgentActionResponse{Error: "malformed restore slot request"})
			return
		}
		resp, slotErr := c.acquireRestoreSlotScopedWithErr(ctx, verifiedNode, slotReq)
		if !resp.OK && resp.Error != "" {
			code := http.StatusBadRequest
			if isAgentActionForbiddenError(slotErr) {
				code = http.StatusForbidden
			}
			writeErrorResp(code, resp, slotErr, resp.Error, "", false)
			return
		}
		writeAgentActionJSON(w, http.StatusOK, resp)

	case workload.ActionReleaseRestoreSlot, "ReleaseRestoreSlot":
		if c.leaderElectionEnabled.Load() && !c.isLeader.Load() && r.Header.Get("X-Hibernaut-Leader-Forwarded") == "" {
			if fwdResp, fwdCode, fwdDenyReason, ok := c.forwardRestoreSlotToLeader(ctx, bearer, body); ok {
				writeErrorResp(fwdCode, fwdResp, nil, fwdResp.Error, fwdDenyReason, true)
				return
			}
			writeAgentActionJSON(w, http.StatusOK, workload.RestoreSlotResponse{
				AgentActionResponse: internalauth.AgentActionResponse{OK: true},
				Granted:             false,
				WaveActive:          true,
				BudgetGbps:          c.effectiveRegionalBudgetGbps(),
			})
			return
		}
		var slotReq workload.RestoreSlotRequest
		if err := json.Unmarshal(body, &slotReq); err != nil {
			writeAgentActionJSON(w, http.StatusBadRequest, internalauth.AgentActionResponse{Error: "malformed restore slot release request"})
			return
		}
		resp := c.releaseRestoreSlotScoped(ctx, verifiedNode, slotReq)
		writeAgentActionJSON(w, http.StatusOK, resp)

	case internalauth.ActionMintWIToken:
		tok, expSec, err := c.mintWITokenScoped(ctx, verifiedNode, req.Audience)
		if err != nil {
			code := http.StatusInternalServerError
			if isAgentActionForbiddenError(err) {
				code = http.StatusForbidden
			}
			writeErrorResp(code, internalauth.AgentActionResponse{Error: err.Error()}, err, err.Error(), "", false)
			return
		}
		writeAgentActionJSON(w, http.StatusOK, internalauth.AgentActionResponse{
			OK:        true,
			Token:     tok,
			ExpiresIn: int(expSec),
		})

	case internalauth.ActionGangCutRequest, internalauth.ActionGangReport:
		c.handleGangAgentActionTyped(ctx, req.Action, verifiedNode, body, func(code int, resp any, denyErr error, errMsg string, leaderForwarded bool) {
			writeErrorResp(code, resp, denyErr, errMsg, "", leaderForwarded)
		})

	default:
		writeAgentActionJSON(w, http.StatusBadRequest, internalauth.AgentActionResponse{Error: fmt.Sprintf("unknown action %q", req.Action)})
	}
}

func isValidWorkloadIdentityProject(proj string) bool {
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

func isAllowedWorkloadIdentityAudience(aud string) bool {
	aud = strings.TrimSpace(aud)
	if aud == "" || len(aud) > 512 || strings.ContainsAny(aud, " \t\r\n") {
		return false
	}
	if cfgPool := strings.TrimSpace(os.Getenv("GCP_WORKLOAD_IDENTITY_POOL")); cfgPool != "" && aud == cfgPool {
		return true
	}
	if cfgProv := strings.TrimSpace(os.Getenv("GCP_WORKLOAD_IDENTITY_PROVIDER")); cfgProv != "" && aud == cfgProv {
		return true
	}
	if strings.HasPrefix(aud, "//iam.googleapis.com/") {
		return len(aud) > len("//iam.googleapis.com/") && !strings.Contains(aud, "://")
	}
	if strings.HasPrefix(aud, "https://iam.googleapis.com/") {
		return len(aud) > len("https://iam.googleapis.com/")
	}
	if strings.HasPrefix(aud, "identitynamespace:") {
		rest := strings.TrimPrefix(aud, "identitynamespace:")
		idx := strings.Index(rest, ".svc.id.goog")
		if idx <= 0 || !isValidWorkloadIdentityProject(rest[:idx]) {
			return false
		}
		after := rest[idx+len(".svc.id.goog"):]
		return after == "" || (strings.HasPrefix(after, ":") && len(after) > 1)
	}
	if strings.Contains(aud, "://") {
		return false
	}
	idx := strings.Index(aud, ".svc.id.goog")
	if idx <= 0 || !isValidWorkloadIdentityProject(aud[:idx]) {
		return false
	}
	after := aud[idx+len(".svc.id.goog"):]
	return after == "" || (strings.HasPrefix(after, "/") && len(after) > 1)
}

func (c *Controller) mintWITokenScoped(ctx context.Context, verifiedNode, audience string) (string, int64, error) {
	kubeClient := c.webhookKubeClient()
	if c == nil || kubeClient == nil {
		return "", 0, fmt.Errorf("kubernetes client unavailable")
	}
	aud := strings.TrimSpace(audience)
	if !isAllowedWorkloadIdentityAudience(aud) {
		return "", 0, newAgentActionDenial(agentActionDenyInvalidReq, "forbidden: invalid Workload Identity audience %q from node %q", aud, verifiedNode)
	}
	ctrlNS := cmp.Or(strings.TrimSpace(c.podNamespace), "hibernaut-system")
	agentSA := cmp.Or(strings.TrimSpace(c.agentServiceAccount), "hibernaut-agent-sa")
	expSec := int64(3600)
	tr, err := kubeClient.CoreV1().ServiceAccounts(ctrlNS).CreateToken(ctx, agentSA, &authenticationv1.TokenRequest{
		Spec: authenticationv1.TokenRequestSpec{
			Audiences:         []string{aud},
			ExpirationSeconds: &expSec,
		},
	}, metav1.CreateOptions{})
	if err != nil {
		return "", 0, fmt.Errorf("CreateToken for %s/%s: %w", ctrlNS, agentSA, err)
	}
	tok := strings.TrimSpace(tr.Status.Token)
	if tok == "" {
		return "", 0, fmt.Errorf("CreateToken returned empty token for %s/%s", ctrlNS, agentSA)
	}
	actualExp := expSec
	if !tr.Status.ExpirationTimestamp.IsZero() {
		if rem := int64(tr.Status.ExpirationTimestamp.Time.Sub(c.now()).Seconds()); rem > 0 {
			actualExp = rem
		}
	}
	return tok, actualExp, nil
}

const (
	maxRestoreSlotWaitersTotal   = 512
	maxRestoreSlotWaitersPerNode = 64
)

type persistedRestoreSlotState struct {
	Leases  map[string]restoreSlotLease `json:"leases,omitempty"`
	Waiters []restoreSlotWaiter         `json:"waiters,omitempty"`
}

func restoreSlotKey(verifiedNode string, req workload.RestoreSlotRequest) string {
	id := cmp.Or(strings.TrimSpace(req.PodUID), strings.TrimSpace(req.ExpectedPodUID), strings.TrimSpace(req.PodName), strings.TrimSpace(req.SnapshotID), "default")
	return verifiedNode + "/" + id
}

func (c *Controller) resolveLeaderEndpointCached(ctx context.Context, ns, leaderPodName string) string {
	now := c.now()
	c.leaderFwdMu.Lock()
	if c.leaderFwdLeaderID == leaderPodName && c.leaderFwdPodIP != "" && now.Before(c.leaderFwdExpiresAt) {
		ip := c.leaderFwdPodIP
		c.leaderFwdMu.Unlock()
		return ip
	}
	c.leaderFwdMu.Unlock()

	leaderPod := c.getCachedPod(ns, leaderPodName)
	if leaderPod == nil {
		if kubeClient := c.webhookKubeClient(); kubeClient != nil {
			if p, err := kubeClient.CoreV1().Pods(ns).Get(ctx, leaderPodName, metav1.GetOptions{}); err == nil && p != nil {
				leaderPod = p
			}
		}
	}
	if leaderPod == nil {
		return ""
	}
	ip := strings.TrimSpace(leaderPod.Status.PodIP)
	if ip == "" {
		return ""
	}
	c.leaderFwdMu.Lock()
	c.leaderFwdLeaderID = leaderPodName
	c.leaderFwdPodIP = ip
	c.leaderFwdExpiresAt = now.Add(10 * time.Second)
	c.leaderFwdMu.Unlock()
	return ip
}

func (c *Controller) sharedLeaderForwardTransport(caPEM []byte, serverName string) *http.Transport {
	caHash := sha256.Sum256(caPEM)
	c.leaderFwdMu.Lock()
	defer c.leaderFwdMu.Unlock()
	if c.leaderFwdTransport != nil && c.leaderFwdCAHash == caHash && c.leaderFwdServerName == serverName {
		return c.leaderFwdTransport
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caPEM) {
		return nil
	}
	if c.leaderFwdTransport != nil {
		c.leaderFwdTransport.CloseIdleConnections()
	}
	tr := &http.Transport{
		MaxIdleConns:        16,
		MaxIdleConnsPerHost: 8,
		IdleConnTimeout:     60 * time.Second,
		TLSClientConfig: &tls.Config{
			MinVersion: tls.VersionTLS12,
			RootCAs:    pool,
			ServerName: serverName,
		},
	}
	c.leaderFwdTransport = tr
	c.leaderFwdCAHash = caHash
	c.leaderFwdServerName = serverName
	return tr
}

func (c *Controller) forwardRestoreSlotToLeader(ctx context.Context, bearer string, rawBody []byte) (workload.RestoreSlotResponse, int, string, bool) {
	if c == nil {
		return workload.RestoreSlotResponse{}, 0, "", false
	}
	leaderPodName := strings.TrimSpace(ptr.Deref(c.currentLeaderID.Load(), ""))
	if leaderPodName == "" {
		return workload.RestoreSlotResponse{}, 0, "", false
	}
	ns := cmp.Or(strings.TrimSpace(c.podNamespace), "hibernaut-system")
	leaderIP := c.resolveLeaderEndpointCached(ctx, ns, leaderPodName)
	if leaderIP == "" {
		return workload.RestoreSlotResponse{}, 0, "", false
	}
	caPEM := c.currentCABundle()
	if len(caPEM) == 0 {
		return workload.RestoreSlotResponse{}, 0, "", false
	}
	svcName := cmp.Or(strings.TrimSpace(c.webhookSvcName), "hibernaut-controller")
	tr := c.sharedLeaderForwardTransport(caPEM, fmt.Sprintf("%s.%s.svc", svcName, ns))
	if tr == nil {
		return workload.RestoreSlotResponse{}, 0, "", false
	}
	fwdCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	targetURL := fmt.Sprintf("https://%s:8443%s", leaderIP, internalauth.AgentActionPath)
	httpReq, err := http.NewRequestWithContext(fwdCtx, http.MethodPost, targetURL, bytes.NewReader(rawBody))
	if err != nil {
		return workload.RestoreSlotResponse{}, 0, "", false
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Authorization", "Bearer "+bearer)
	httpReq.Header.Set("X-Hibernaut-Leader-Forwarded", "1")
	client := &http.Client{
		Timeout:   2 * time.Second,
		Transport: tr,
	}
	httpResp, err := client.Do(httpReq)
	if err != nil {
		c.leaderFwdMu.Lock()
		if c.leaderFwdPodIP == leaderIP {
			c.leaderFwdPodIP = ""
			c.leaderFwdExpiresAt = time.Time{}
		}
		c.leaderFwdMu.Unlock()
		return workload.RestoreSlotResponse{}, 0, "", false
	}
	defer httpResp.Body.Close()
	if httpResp.StatusCode != http.StatusOK && httpResp.StatusCode != http.StatusForbidden && httpResp.StatusCode != http.StatusBadRequest {
		return workload.RestoreSlotResponse{}, 0, "", false
	}
	var out workload.RestoreSlotResponse
	if err := json.NewDecoder(io.LimitReader(httpResp.Body, 16<<10)).Decode(&out); err != nil {
		return workload.RestoreSlotResponse{}, 0, "", false
	}
	denyReason := ""
	if hdr := strings.TrimSpace(httpResp.Header.Get(agentActionDenyHeader)); hdr != "" {
		denyReason = normalizeAgentActionDenyReason(hdr)
	}
	return out, httpResp.StatusCode, denyReason, true
}

// estimateZeroGPURestoreGbps prices a 0-GPU restore using max(floor, snapshotBytes/target)
// converted to Gbps and capped at nodeCapGbps so 0-GPU restores cannot trigger unthrottled
// regional restore storms while large CPU RAM snapshots scale proportionally.
func estimateZeroGPURestoreGbps(snapshotBytes int64, nodeCapGbps float64) float64 {
	gbps := defaultZeroGPURestoreFloorGbps
	if snapshotBytes > 0 && defaultZeroGPURestoreTargetSeconds > 0 {
		scaled := (float64(snapshotBytes) * 8.0 / 1e9) / defaultZeroGPURestoreTargetSeconds
		if scaled > gbps {
			gbps = scaled
		}
	}
	if nodeCapGbps > 0 && gbps > nodeCapGbps {
		return nodeCapGbps
	}
	return gbps
}

func (c *Controller) resolveZeroGPUSnapshotBytes(ctx context.Context, podNS string, livePod *corev1.Pod, snapID string) int64 {
	if c == nil {
		return 0
	}
	podNS = strings.TrimSpace(podNS)
	snapID = strings.TrimSpace(snapID)
	if snapID == "" && livePod != nil {
		snapID = podRestoreFromSnapshotID(livePod)
	}
	if snapID == "" {
		return 0
	}
	now := c.now()
	if totalBytes, ok := c.snapshotIndexCache.GetTotalBytesBySnapshotID(podNS, snapID, now); ok && totalBytes > 0 {
		return totalBytes
	}
	if cachedBytes, hit := c.zeroGPUSnapBytesCache.Get(podNS, snapID, now); hit {
		return cachedBytes
	}
	if c.currentGCSClient() == nil {
		return 0
	}
	var prefContainer, extraBucket string
	if livePod != nil {
		if len(livePod.Spec.Containers) > 0 {
			prefContainer = strings.TrimSpace(livePod.Spec.Containers[0].Name)
		}
		if livePod.Annotations != nil {
			extraBucket = strings.TrimSpace(livePod.Annotations[annSnapshotBucket])
		}
	}
	lookupCtx, cancel := context.WithTimeout(ctx, defaultZeroGPUSnapshotBytesLookupTimeout)
	defer cancel()
	if _, _, ok, _ := c.resolveCommittedSnapshotContainerAndBucketWithNSChecked(lookupCtx, podNS, nil, snapID, prefContainer, extraBucket); ok {
		if totalBytes, hit := c.snapshotIndexCache.GetTotalBytesBySnapshotID(podNS, snapID, c.now()); hit && totalBytes > 0 {
			c.zeroGPUSnapBytesCache.Put(podNS, snapID, totalBytes, c.now())
			return totalBytes
		}
	}
	// Negative cache miss/timeout for 60s so repeated restore-slot polls and standby
	// forwarding (2s budget) stay non-blocking and use the 10 Gbps floor.
	c.zeroGPUSnapBytesCache.Put(podNS, snapID, 0, c.now())
	return 0
}

func (c *Controller) resolveRequestedRestoreGbps(ctx context.Context, verifiedNode string, req workload.RestoreSlotRequest) float64 {
	gpuCount := req.GPUCount
	hasLivePod := false
	podNS := strings.TrimSpace(req.PodNamespace)
	podName := strings.TrimSpace(req.PodName)
	var livePod *corev1.Pod
	if c != nil && podNS != "" && podName != "" {
		livePod = c.getCachedPod(podNS, podName)
		if livePod == nil {
			if kubeClient := c.webhookKubeClient(); kubeClient != nil {
				if p, err := kubeClient.CoreV1().Pods(podNS).Get(ctx, podName, metav1.GetOptions{}); err == nil && p != nil {
					livePod = p
				}
			}
		}
		if livePod != nil {
			podNode := strings.TrimSpace(livePod.Spec.NodeName)
			if podNode == "" || podNode == verifiedNode {
				gpuCount = workload.PodGPUCount(livePod)
				hasLivePod = true
			}
		}
	}
	nodeCap := c.effectiveEstimatedNodeRestoreGbps()
	// Verified 0-GPU live pods are priced at max(floor, snapshotBytes/target) with a
	// 10 Gbps floor so CPU-only restore waves cannot trigger unthrottled GCS egress storms.
	if hasLivePod && gpuCount == 0 {
		snapBytes := c.resolveZeroGPUSnapshotBytes(ctx, podNS, livePod, req.SnapshotID)
		return estimateZeroGPURestoreGbps(snapBytes, nodeCap)
	}
	if gpuCount > 0 && gpuCount < 8 {
		return capNodeRestoreGbps(defaultSmallPodRestoreGbps, nodeCap)
	}
	return nodeCap
}

func capNodeRestoreGbps(sum, nodeCapGbps float64) float64 {
	if sum < 0 {
		return 0
	}
	if nodeCapGbps > 0 && sum > nodeCapGbps {
		return nodeCapGbps
	}
	return sum
}

func aggregateRestoreSlotUsageByNode(leases map[string]restoreSlotLease, nodeCapGbps float64) (float64, map[string]float64) {
	nodeRaw := make(map[string]float64, len(leases))
	var unnamed float64
	for _, lease := range leases {
		if lease.Gbps <= 0 {
			continue
		}
		if node := strings.TrimSpace(lease.NodeName); node != "" {
			nodeRaw[node] += lease.Gbps
		} else {
			unnamed += lease.Gbps
		}
	}
	used := unnamed
	for _, sum := range nodeRaw {
		used += capNodeRestoreGbps(sum, nodeCapGbps)
	}
	return used, nodeRaw
}

func sweepRestoreSlotState(state *persistedRestoreSlotState, now time.Time, nodeCapGbps float64) float64 {
	if state.Leases == nil {
		state.Leases = make(map[string]restoreSlotLease)
	}
	for k, lease := range state.Leases {
		if !now.Before(lease.ExpiresAt) {
			delete(state.Leases, k)
		}
	}
	if len(state.Waiters) > 0 {
		kept := state.Waiters[:0]
		for _, w := range state.Waiters {
			if _, hasLease := state.Leases[w.Key]; hasLease {
				continue
			}
			if !w.LastPolledAt.IsZero() && now.Sub(w.LastPolledAt) > restoreSlotWaiterStaleTTL {
				continue
			}
			kept = append(kept, w)
		}
		state.Waiters = kept
	}
	used, _ := aggregateRestoreSlotUsageByNode(state.Leases, nodeCapGbps)
	return used
}

func removeRestoreSlotWaiter(waiters []restoreSlotWaiter, key, verifiedNode, snapID string) []restoreSlotWaiter {
	if len(waiters) == 0 {
		return waiters
	}
	kept := make([]restoreSlotWaiter, 0, len(waiters))
	for _, w := range waiters {
		if w.Key == key || (snapID != "" && w.NodeName == verifiedNode && w.SnapshotID == snapID) {
			continue
		}
		kept = append(kept, w)
	}
	return kept
}

func upsertRestoreSlotWaiter(waiters []restoreSlotWaiter, entry restoreSlotWaiter) ([]restoreSlotWaiter, bool) {
	for i := range waiters {
		if waiters[i].Key == entry.Key {
			waiters[i].Gbps = entry.Gbps
			waiters[i].LastPolledAt = entry.LastPolledAt
			if entry.PodNamespace != "" {
				waiters[i].PodNamespace = entry.PodNamespace
			}
			if entry.PodName != "" {
				waiters[i].PodName = entry.PodName
			}
			if entry.PodUID != "" {
				waiters[i].PodUID = entry.PodUID
			}
			if entry.SnapshotID != "" {
				waiters[i].SnapshotID = entry.SnapshotID
			}
			return waiters, true
		}
	}
	if len(waiters) >= maxRestoreSlotWaitersTotal {
		return waiters, false
	}
	nodeCount := 0
	for _, w := range waiters {
		if w.NodeName == entry.NodeName {
			nodeCount++
		}
	}
	if nodeCount >= maxRestoreSlotWaitersPerNode {
		return waiters, false
	}
	return append(waiters, entry), true
}

func (c *Controller) hasCachedActiveRestoreSlotLease(key string, now time.Time) bool {
	if c == nil || key == "" {
		return false
	}
	c.restoreSlotMu.Lock()
	defer c.restoreSlotMu.Unlock()
	if c.restoreSlotLeases == nil {
		return false
	}
	lease, ok := c.restoreSlotLeases[key]
	return ok && now.Before(lease.ExpiresAt)
}

func (c *Controller) mutateRestoreSlotState(ctx context.Context, fn func(*persistedRestoreSlotState) workload.RestoreSlotResponse) workload.RestoreSlotResponse {
	resp, _ := c.mutateRestoreSlotStateConditional(ctx, func(st *persistedRestoreSlotState) (workload.RestoreSlotResponse, bool) {
		return fn(st), true
	})
	return resp
}

func (c *Controller) mutateRestoreSlotStateConditional(ctx context.Context, fn func(*persistedRestoreSlotState) (workload.RestoreSlotResponse, bool)) (workload.RestoreSlotResponse, bool) {
	c.restoreSlotMu.Lock()
	defer c.restoreSlotMu.Unlock()

	applyLocal := func() (workload.RestoreSlotResponse, bool) {
		st := persistedRestoreSlotState{
			Leases:  c.restoreSlotLeases,
			Waiters: slices.Clone(c.restoreSlotWaiters),
		}
		if st.Leases == nil {
			st.Leases = make(map[string]restoreSlotLease)
		}
		resp, persist := fn(&st)
		if !persist {
			return resp, false
		}
		c.restoreSlotLeases = st.Leases
		c.restoreSlotWaiters = st.Waiters
		return resp, true
	}

	failClosedStandby := func() (workload.RestoreSlotResponse, bool) {
		return workload.RestoreSlotResponse{
			AgentActionResponse: internalauth.AgentActionResponse{OK: true},
			Granted:             false,
			RetryAfterMs:        1000,
			WaveActive:          true,
			BudgetGbps:          c.effectiveRegionalBudgetGbps(),
		}, true
	}

	kubeClient := c.webhookKubeClient()
	if kubeClient == nil || !parseControllerBoolEnv("HIBERNAUT_HA_SHARED_RESTORE_SLOTS", true) {
		if c != nil && c.leaderElectionEnabled.Load() {
			return failClosedStandby()
		}
		return applyLocal()
	}

	ns := cmp.Or(strings.TrimSpace(c.podNamespace), "hibernaut-system")
	for attempt := 0; attempt < 12; attempt++ {
		if attempt > 0 {
			time.Sleep(time.Duration(5+attempt*4) * time.Millisecond)
		}
		cm, err := kubeClient.CoreV1().ConfigMaps(ns).Get(ctx, restoreSlotsConfigMapName, metav1.GetOptions{})
		if err != nil {
			if !apierrors.IsNotFound(err) {
				c.log.Info("Failing closed on restore-slot acquisition after ConfigMap read error", "error", err.Error())
				return failClosedStandby()
			}
			st := persistedRestoreSlotState{
				Leases: make(map[string]restoreSlotLease),
			}
			resp, persist := fn(&st)
			if !persist {
				return resp, false
			}
			raw, mErr := json.Marshal(st)
			if mErr != nil {
				return failClosedStandby()
			}
			newCM := &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{
					Name:      restoreSlotsConfigMapName,
					Namespace: ns,
				},
				Data: map[string]string{
					"state.json": string(raw),
				},
			}
			if _, cErr := kubeClient.CoreV1().ConfigMaps(ns).Create(ctx, newCM, metav1.CreateOptions{}); cErr == nil {
				c.restoreSlotLeases = st.Leases
				c.restoreSlotWaiters = st.Waiters
				return resp, true
			} else if apierrors.IsAlreadyExists(cErr) {
				continue
			} else {
				c.log.Info("Failing closed on restore-slot acquisition after ConfigMap create error", "error", cErr.Error())
				return failClosedStandby()
			}
		}

		var st persistedRestoreSlotState
		if raw := strings.TrimSpace(cm.Data["state.json"]); raw != "" {
			_ = json.Unmarshal([]byte(raw), &st)
		}
		if st.Leases == nil {
			st.Leases = make(map[string]restoreSlotLease)
		}
		resp, persist := fn(&st)
		if !persist {
			return resp, false
		}
		raw, mErr := json.Marshal(st)
		if mErr != nil {
			return failClosedStandby()
		}
		cmCopy := cm.DeepCopy()
		if cmCopy.Data == nil {
			cmCopy.Data = make(map[string]string)
		}
		cmCopy.Data["state.json"] = string(raw)
		if _, uErr := kubeClient.CoreV1().ConfigMaps(ns).Update(ctx, cmCopy, metav1.UpdateOptions{}); uErr == nil {
			c.restoreSlotLeases = st.Leases
			c.restoreSlotWaiters = st.Waiters
			return resp, true
		} else if !apierrors.IsConflict(uErr) {
			c.log.Info("Failing closed on restore-slot acquisition after ConfigMap update error", "error", uErr.Error())
			return failClosedStandby()
		}
	}
	return failClosedStandby()
}

func isPodDeadDeletedOrAlreadyRestored(pod *corev1.Pod, expectedUID string) bool {
	if pod == nil {
		return true
	}
	if expectedUID != "" && string(pod.UID) != expectedUID {
		return true
	}
	if pod.DeletionTimestamp != nil || pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed || isPodDisowned(pod) {
		return true
	}
	if podRestoreFromSnapshotID(pod) == "" {
		return true
	}
	if pod.Annotations != nil {
		if pod.Annotations["hibernaut.gke.io/restored"] == "true" ||
			pod.Annotations["hibernaut.gke.io/cold-restarted"] == "true" ||
			strings.TrimSpace(pod.Annotations[workload.AnnotationRestoredAt]) != "" {
			return true
		}
	}
	return false
}

func (c *Controller) shouldPruneRestoreSlotHolder(ctx context.Context, nodeName, podNS, podName, podUID string) bool {
	if c == nil {
		return false
	}
	nodeName = strings.TrimSpace(nodeName)
	if nodeName != "" && !c.isNodeReachableForRunningPod(ctx, nodeName, 20*time.Second) {
		return true
	}
	podNS = strings.TrimSpace(podNS)
	podName = strings.TrimSpace(podName)
	if podNS == "" || podName == "" {
		return false
	}
	livePod := c.getCachedPod(podNS, podName)
	if livePod == nil {
		if kubeClient := c.webhookKubeClient(); kubeClient != nil {
			p, err := kubeClient.CoreV1().Pods(podNS).Get(ctx, podName, metav1.GetOptions{})
			if err != nil {
				if apierrors.IsNotFound(err) {
					return true
				}
				return false
			}
			livePod = p
		} else {
			return false
		}
	}
	return isPodDeadDeletedOrAlreadyRestored(livePod, strings.TrimSpace(podUID))
}

// reconcileRestoreSlots prunes restore-slot leases and FIFO waiters belonging to
// dead, deleted, or already-restored Pods so orphaned slots never block regional
// restore bandwidth until their 180s TTL expires.
func (c *Controller) reconcileRestoreSlots(ctx context.Context) {
	if c == nil {
		return
	}
	kubeClient := c.webhookKubeClient()
	ns := cmp.Or(strings.TrimSpace(c.podNamespace), "hibernaut-system")
	now := c.now()

	c.restoreSlotMu.Lock()
	defer c.restoreSlotMu.Unlock()

	pruneState := func(st *persistedRestoreSlotState) bool {
		changed := false
		for k, lease := range st.Leases {
			if !now.Before(lease.ExpiresAt) || c.shouldPruneRestoreSlotHolder(ctx, lease.NodeName, lease.PodNamespace, lease.PodName, lease.PodUID) {
				delete(st.Leases, k)
				changed = true
			}
		}
		if len(st.Waiters) > 0 {
			kept := st.Waiters[:0]
			for _, w := range st.Waiters {
				if _, hasLease := st.Leases[w.Key]; hasLease {
					changed = true
					continue
				}
				if (!w.LastPolledAt.IsZero() && now.Sub(w.LastPolledAt) > restoreSlotWaiterStaleTTL) ||
					c.shouldPruneRestoreSlotHolder(ctx, w.NodeName, w.PodNamespace, w.PodName, w.PodUID) {
					changed = true
					continue
				}
				kept = append(kept, w)
			}
			st.Waiters = kept
		}
		return changed
	}

	if kubeClient == nil || !parseControllerBoolEnv("HIBERNAUT_HA_SHARED_RESTORE_SLOTS", true) {
		st := persistedRestoreSlotState{
			Leases:  c.restoreSlotLeases,
			Waiters: slices.Clone(c.restoreSlotWaiters),
		}
		if pruneState(&st) {
			c.restoreSlotLeases = st.Leases
			c.restoreSlotWaiters = st.Waiters
		}
		return
	}

	cm, err := kubeClient.CoreV1().ConfigMaps(ns).Get(ctx, restoreSlotsConfigMapName, metav1.GetOptions{})
	if err != nil || cm == nil {
		return
	}
	var st persistedRestoreSlotState
	if raw := strings.TrimSpace(cm.Data["state.json"]); raw != "" {
		if json.Unmarshal([]byte(raw), &st) != nil {
			return
		}
	}
	if !pruneState(&st) {
		return
	}
	raw, err := json.Marshal(st)
	if err != nil {
		return
	}
	cmCopy := cm.DeepCopy()
	if cmCopy.Data == nil {
		cmCopy.Data = make(map[string]string)
	}
	cmCopy.Data["state.json"] = string(raw)
	if _, uErr := kubeClient.CoreV1().ConfigMaps(ns).Update(ctx, cmCopy, metav1.UpdateOptions{}); uErr == nil {
		c.restoreSlotLeases = st.Leases
		c.restoreSlotWaiters = st.Waiters
	}
}

func (c *Controller) verifyAcquireRestoreSlotPod(ctx context.Context, verifiedNode string, req workload.RestoreSlotRequest) error {
	podNS := strings.TrimSpace(req.PodNamespace)
	podName := strings.TrimSpace(req.PodName)
	reqPodUID := strings.TrimSpace(req.PodUID)
	reqExpUID := strings.TrimSpace(req.ExpectedPodUID)
	if reqPodUID != "" && reqExpUID != "" && reqPodUID != reqExpUID {
		return newAgentActionDenial(agentActionDenyInvalidReq, "forbidden: pod %s/%s podUID %q conflicts with expectedPodUID %q", podNS, podName, reqPodUID, reqExpUID)
	}
	expUID := cmp.Or(reqPodUID, reqExpUID)
	if podNS == "" || podName == "" {
		return newAgentActionDenial(agentActionDenyInvalidReq, "forbidden: podNamespace and podName are required")
	}
	if expUID == "" {
		return newAgentActionDenial(agentActionDenyInvalidReq, "forbidden: podUID is required for pod %s/%s", podNS, podName)
	}
	if snapID := strings.TrimSpace(req.SnapshotID); snapID != "" {
		if len(snapID) > 128 || strings.ContainsAny(snapID, " \t\r\n") {
			return newAgentActionDenial(agentActionDenyInvalidReq, "forbidden: invalid snapshotID length or characters")
		}
	}
	if c.isProtectedNamespace(podNS) {
		return newAgentActionDenial(agentActionDenyPolicy, "forbidden namespace %q", podNS)
	}
	kubeClient := c.webhookKubeClient()
	var livePod *corev1.Pod
	if kubeClient != nil {
		p, err := kubeClient.CoreV1().Pods(podNS).Get(ctx, podName, metav1.GetOptions{})
		if err != nil {
			if apierrors.IsNotFound(err) {
				return newAgentActionDenial(agentActionDenyPolicy, "forbidden: pod %s/%s not found", podNS, podName)
			}
			return err
		}
		livePod = p
	} else {
		livePod = c.getCachedPod(podNS, podName)
		if livePod == nil {
			return nil
		}
	}
	if strings.TrimSpace(livePod.Spec.NodeName) != verifiedNode {
		return newAgentActionDenial(agentActionDenyNodeScope, "forbidden: pod %s/%s is scheduled on %q, not caller node %q", podNS, podName, livePod.Spec.NodeName, verifiedNode)
	}
	if string(livePod.UID) != expUID {
		return newAgentActionDenial(agentActionDenyInvalidReq, "forbidden: pod %s/%s UID %q does not match expected %q", podNS, podName, livePod.UID, expUID)
	}
	if !isHibernautManagedPod(livePod) {
		return newAgentActionDenial(agentActionDenyPolicy, "forbidden: pod %s/%s is not managed by Hibernaut", podNS, podName)
	}
	if isPodDisowned(livePod) {
		return newAgentActionDenial(agentActionDenyPolicy, "forbidden: pod %s/%s is disowned", podNS, podName)
	}
	if podRestoreFromSnapshotID(livePod) == "" {
		return newAgentActionDenial(agentActionDenySnapshotScope, "forbidden: pod %s/%s has no valid restore-from snapshot annotation", podNS, podName)
	}
	if isPodDeadDeletedOrAlreadyRestored(livePod, expUID) {
		return newAgentActionDenial(agentActionDenyPolicy, "forbidden: pod %s/%s is terminated, deleting, or already restored", podNS, podName)
	}
	if dynClient := c.webhookDynamicClient(); !isNilDynamicClient(dynClient) {
		var migName string
		if t, ok, _, _, _ := c.resolvePodTargetDetailed(ctx, livePod); ok && t.HibernautName != "" {
			migName = t.HibernautName
		} else {
			migName = cmp.Or(
				strings.TrimSpace(livePod.Annotations[workload.AnnotationMigrationName]),
				strings.TrimSpace(livePod.Labels[workload.LabelMigration]),
				strings.TrimSpace(workload.ParentBatchJobName(livePod)),
			)
		}
		if migName != "" {
			sm, smErr := dynClient.Resource(hibernautGVR).Namespace(podNS).Get(ctx, migName, metav1.GetOptions{})
			if smErr != nil && !apierrors.IsNotFound(smErr) {
				return fmt.Errorf("get Hibernaut %s/%s: %w", podNS, migName, smErr)
			}
			if smErr == nil && sm != nil {
				curPhase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
				curPhase = strings.TrimSpace(curPhase)
				if curPhase == "Completed" || curPhase == "Failed" {
					return newAgentActionDenial(agentActionDenyPolicy, "forbidden: Hibernaut %s/%s is in terminal phase %q", podNS, migName, curPhase)
				}
			}
		}
	}
	return nil
}

func (c *Controller) acquireRestoreSlotScoped(ctx context.Context, verifiedNode string, req workload.RestoreSlotRequest) workload.RestoreSlotResponse {
	resp, _ := c.acquireRestoreSlotScopedWithErr(ctx, verifiedNode, req)
	return resp
}

func (c *Controller) acquireRestoreSlotScopedWithErr(ctx context.Context, verifiedNode string, req workload.RestoreSlotRequest) (workload.RestoreSlotResponse, error) {
	if vErr := c.verifyAcquireRestoreSlotPod(ctx, verifiedNode, req); vErr != nil {
		return workload.RestoreSlotResponse{
			AgentActionResponse: internalauth.AgentActionResponse{Error: vErr.Error()},
			Granted:             false,
		}, vErr
	}
	return c.acquireRestoreSlotVerified(ctx, verifiedNode, req), nil
}

func (c *Controller) acquireRestoreSlotVerified(ctx context.Context, verifiedNode string, req workload.RestoreSlotRequest) workload.RestoreSlotResponse {
	now := c.now()
	ttl := c.effectiveRestoreSlotLeaseTTL()
	budget := c.effectiveRegionalBudgetGbps()
	nodeCap := c.effectiveEstimatedNodeRestoreGbps()
	key := restoreSlotKey(verifiedNode, req)
	snapID := strings.TrimSpace(req.SnapshotID)
	podNS := strings.TrimSpace(req.PodNamespace)
	podName := strings.TrimSpace(req.PodName)
	podUID := cmp.Or(strings.TrimSpace(req.PodUID), strings.TrimSpace(req.ExpectedPodUID))

	// Fast path for active-lease renewal: renew without calling resolveRequestedRestoreGbps
	// (avoiding GCS lookups on 60s 0-GPU lease renewals). If the authoritative ConfigMap no
	// longer holds key, fall through to normal pricing and admission.
	if c.hasCachedActiveRestoreSlotLease(key, now) {
		if resp, renewed := c.mutateRestoreSlotStateConditional(ctx, func(st *persistedRestoreSlotState) (workload.RestoreSlotResponse, bool) {
			used := sweepRestoreSlotState(st, now, nodeCap)
			existing, ok := st.Leases[key]
			if !ok {
				return workload.RestoreSlotResponse{}, false
			}
			existing.ExpiresAt = now.Add(ttl)
			if podNS != "" {
				existing.PodNamespace = podNS
			}
			if podName != "" {
				existing.PodName = podName
			}
			if podUID != "" {
				existing.PodUID = podUID
			}
			st.Leases[key] = existing
			st.Waiters = removeRestoreSlotWaiter(st.Waiters, key, verifiedNode, "")
			return workload.RestoreSlotResponse{
				AgentActionResponse: internalauth.AgentActionResponse{OK: true},
				Granted:             true,
				WaveActive:          len(st.Leases) > 1 || len(st.Waiters) > 0,
				UsedGbps:            used,
				BudgetGbps:          budget,
			}, true
		}); renewed {
			return resp
		}
	}

	reqGbps := c.resolveRequestedRestoreGbps(ctx, verifiedNode, req)

	return c.mutateRestoreSlotState(ctx, func(st *persistedRestoreSlotState) workload.RestoreSlotResponse {
		used := sweepRestoreSlotState(st, now, nodeCap)
		if existing, ok := st.Leases[key]; ok {
			existing.ExpiresAt = now.Add(ttl)
			if podNS != "" {
				existing.PodNamespace = podNS
			}
			if podName != "" {
				existing.PodName = podName
			}
			if podUID != "" {
				existing.PodUID = podUID
			}
			st.Leases[key] = existing
			st.Waiters = removeRestoreSlotWaiter(st.Waiters, key, verifiedNode, "")
			return workload.RestoreSlotResponse{
				AgentActionResponse: internalauth.AgentActionResponse{OK: true},
				Granted:             true,
				WaveActive:          len(st.Leases) > 1 || len(st.Waiters) > 0,
				UsedGbps:            used,
				BudgetGbps:          budget,
			}
		}
		if reqGbps <= 0 {
			st.Waiters = removeRestoreSlotWaiter(st.Waiters, key, verifiedNode, "")
			return workload.RestoreSlotResponse{
				AgentActionResponse: internalauth.AgentActionResponse{OK: true},
				Granted:             true,
				WaveActive:          len(st.Leases) > 0 || len(st.Waiters) > 0,
				UsedGbps:            used,
				BudgetGbps:          budget,
			}
		}

		// Work-conserving FIFO priority with 15s anti-starvation reservation and per-node
		// egress capping: cap each node's aggregate lease charge at min(sum(node_leases), nodeCap)
		// so co-packed sub-node restores (e.g. 8x 1-GPU on one node) share their physical node NIC
		// budget instead of charging 200 Gbps and starving other nodes.
		_, nodeRaw := aggregateRestoreSlotUsageByNode(st.Leases, nodeCap)
		nodeReserved := make(map[string]float64, len(nodeRaw))
		for n, sum := range nodeRaw {
			nodeReserved[n] = sum
		}
		var reservedAhead float64
		for idx, w := range st.Waiters {
			if w.Key == key {
				break
			}
			wNode := strings.TrimSpace(w.NodeName)
			wDelta := w.Gbps
			if wNode != "" {
				curNode := nodeReserved[wNode]
				wDelta = capNodeRestoreGbps(curNode+w.Gbps, nodeCap) - capNodeRestoreGbps(curNode, nodeCap)
			}
			oldestStarving := idx == 0 && !w.EnqueuedAt.IsZero() && now.Sub(w.EnqueuedAt) >= 15*time.Second
			if oldestStarving || (len(st.Leases) == 0 && reservedAhead == 0 && wDelta > budget) || used+reservedAhead+wDelta <= budget {
				reservedAhead += wDelta
				if wNode != "" {
					nodeReserved[wNode] += w.Gbps
				}
			}
		}
		reqDelta := reqGbps
		if vNode := strings.TrimSpace(verifiedNode); vNode != "" {
			curNode := nodeReserved[vNode]
			reqDelta = capNodeRestoreGbps(curNode+reqGbps, nodeCap) - capNodeRestoreGbps(curNode, nodeCap)
		}

		if (len(st.Leases) > 0 || reservedAhead > 0) && used+reservedAhead+reqDelta > budget {
			var enqueued bool
			st.Waiters, enqueued = upsertRestoreSlotWaiter(st.Waiters, restoreSlotWaiter{
				Key:          key,
				NodeName:     verifiedNode,
				PodNamespace: podNS,
				PodName:      podName,
				PodUID:       podUID,
				SnapshotID:   snapID,
				Gbps:         reqGbps,
				EnqueuedAt:   now,
				LastPolledAt: now,
			})
			c.log.Info("Deferring restore download under regional GCS egress budget",
				"node", verifiedNode,
				"pod", req.PodName,
				"snapshotID", req.SnapshotID,
				"requestedGbps", reqGbps,
				"marginalGbps", reqDelta,
				"usedGbps", used,
				"reservedAheadGbps", reservedAhead,
				"budgetGbps", budget,
				"queueDepth", len(st.Waiters),
				"queueFull", !enqueued,
				"wave_active", true,
			)
			return workload.RestoreSlotResponse{
				AgentActionResponse: internalauth.AgentActionResponse{OK: true},
				Granted:             false,
				RetryAfterMs:        2000,
				WaveActive:          true,
				UsedGbps:            used,
				BudgetGbps:          budget,
			}
		}

		st.Waiters = removeRestoreSlotWaiter(st.Waiters, key, verifiedNode, "")
		st.Leases[key] = restoreSlotLease{
			NodeName:     verifiedNode,
			PodNamespace: podNS,
			PodName:      podName,
			PodUID:       podUID,
			SnapshotID:   snapID,
			Gbps:         reqGbps,
			ExpiresAt:    now.Add(ttl),
		}
		newUsed, _ := aggregateRestoreSlotUsageByNode(st.Leases, nodeCap)
		waveActive := len(st.Leases) > 1 || len(st.Waiters) > 0
		c.log.Info("Granted regional restore bandwidth slot",
			"node", verifiedNode,
			"pod", req.PodName,
			"snapshotID", req.SnapshotID,
			"grantedGbps", reqGbps,
			"marginalGbps", reqDelta,
			"usedGbps", newUsed,
			"budgetGbps", budget,
			"activeSlots", len(st.Leases),
			"waitingSlots", len(st.Waiters),
			"wave_active", waveActive,
		)
		return workload.RestoreSlotResponse{
			AgentActionResponse: internalauth.AgentActionResponse{OK: true},
			Granted:             true,
			WaveActive:          waveActive,
			UsedGbps:            newUsed,
			BudgetGbps:          budget,
		}
	})
}

func (c *Controller) releaseRestoreSlotScoped(ctx context.Context, verifiedNode string, req workload.RestoreSlotRequest) workload.RestoreSlotResponse {
	now := c.now()
	budget := c.effectiveRegionalBudgetGbps()
	nodeCap := c.effectiveEstimatedNodeRestoreGbps()
	key := restoreSlotKey(verifiedNode, req)
	snap := strings.TrimSpace(req.SnapshotID)

	return c.mutateRestoreSlotState(ctx, func(st *persistedRestoreSlotState) workload.RestoreSlotResponse {
		if st.Leases != nil {
			if _, exists := st.Leases[key]; exists {
				delete(st.Leases, key)
			} else if snap != "" {
				for k, lease := range st.Leases {
					if lease.NodeName == verifiedNode && lease.SnapshotID == snap {
						delete(st.Leases, k)
					}
				}
			}
		}
		st.Waiters = removeRestoreSlotWaiter(st.Waiters, key, verifiedNode, snap)
		used := sweepRestoreSlotState(st, now, nodeCap)
		return workload.RestoreSlotResponse{
			AgentActionResponse: internalauth.AgentActionResponse{OK: true},
			Granted:             false,
			WaveActive:          len(st.Leases) > 1 || len(st.Waiters) > 0,
			UsedGbps:            used,
			BudgetGbps:          budget,
		}
	})
}

const plannedFlexStartHandoffSnapshottingPrefix = workload.PlannedFlexStartHandoffSnapshottingPrefix

// isPlannedFlexStartHandoffSnapshotting reports whether sm carries the capture-start
// status.message built via workload.FormatCaptureDetectedMessage for a proactive
// Flex-Start planned handoff rather than an imminent node preemption.
func isPlannedFlexStartHandoffSnapshotting(sm *unstructured.Unstructured) bool {
	if sm == nil {
		return false
	}
	msg, _, _ := unstructured.NestedString(sm.Object, "status", "message")
	return strings.HasPrefix(strings.TrimSpace(msg), plannedFlexStartHandoffSnapshottingPrefix)
}

// preservePlannedFlexStartHandoffPrefix appends nextMsg after an existing
// FlexStartPlannedHandoff capture-start message so concurrent Snapshotting status
// updates (Kueue eviction/re-admission, collision notes, or anti-affinity relaxation)
// keep the non-preempting fallback cordon prefix intact at the front of status.message.
func preservePlannedFlexStartHandoffPrefix(sm *unstructured.Unstructured, nextMsg string) string {
	if !isPlannedFlexStartHandoffSnapshotting(sm) {
		return nextMsg
	}
	curMsg, _, _ := unstructured.NestedString(sm.Object, "status", "message")
	curMsg = strings.TrimSpace(curMsg)
	nextMsg = strings.TrimSpace(nextMsg)
	if nextMsg == "" {
		return truncateUTF8Bytes(curMsg, maxHibernautStatusMsgLen)
	}
	return truncateUTF8Bytes(curMsg+" "+nextMsg, maxHibernautStatusMsgLen)
}

func (c *Controller) uncordonRecoveredNodes(ctx context.Context) {
	if c == nil || c.clientset == nil {
		return
	}
	if c.listersReady() {
		c.informersMu.RLock()
		lister := c.nodeLister
		synced := c.nodeInformerSynced
		c.informersMu.RUnlock()
		if lister != nil && synced != nil && synced() {
			sel := labels.SelectorFromSet(labels.Set{"hibernaut.gke.io/preempting": "true"})
			if nodes, err := lister.List(sel); err == nil {
				for _, n := range nodes {
					if n != nil && n.Spec.Unschedulable {
						_ = c.uncordonNodeScoped(ctx, n.Name)
					}
				}
				return
			}
		}
	}
	nodes, err := c.clientset.CoreV1().Nodes().List(ctx, metav1.ListOptions{
		LabelSelector: "hibernaut.gke.io/preempting=true",
	})
	if err != nil {
		return
	}
	for i := range nodes.Items {
		n := &nodes.Items[i]
		if n.Spec.Unschedulable {
			_ = c.uncordonNodeScoped(ctx, n.Name)
		}
	}
}

func isNodeReadyForUncordon(node *corev1.Node) bool {
	if node == nil || len(node.Status.Conditions) == 0 {
		return true
	}
	for _, cond := range node.Status.Conditions {
		if cond.Type == corev1.NodeReady {
			return cond.Status == corev1.ConditionTrue
		}
	}
	return false
}

func (c *Controller) cordonNodeScoped(ctx context.Context, nodeName string, preempting bool) error {
	kubeClient := c.webhookKubeClient()
	if kubeClient == nil {
		return fmt.Errorf("kubernetes client unavailable")
	}
	for attempt := 0; attempt < 3; attempt++ {
		node, err := kubeClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			if apierrors.IsNotFound(err) {
				return nil
			}
			return err
		}
		bootID := strings.TrimSpace(node.Status.NodeInfo.BootID)
		alreadyPreempting := node.Labels != nil &&
			node.Labels["hibernaut.gke.io/preempting"] == "true" &&
			node.Annotations != nil &&
			node.Annotations["hibernaut.gke.io/preempted-boot-id"] == bootID &&
			node.Annotations["hibernaut.gke.io/preempted-at"] != ""
		if node.Spec.Unschedulable && (!preempting || alreadyPreempting) {
			return nil
		}
		nodeCopy := node.DeepCopy()
		nodeCopy.Spec.Unschedulable = true
		if preempting {
			if nodeCopy.Labels == nil {
				nodeCopy.Labels = make(map[string]string)
			}
			nodeCopy.Labels["hibernaut.gke.io/preempting"] = "true"
			if nodeCopy.Annotations == nil {
				nodeCopy.Annotations = make(map[string]string)
			}
			nodeCopy.Annotations["hibernaut.gke.io/preempted-at"] = c.now().UTC().Format(time.RFC3339)
			nodeCopy.Annotations["hibernaut.gke.io/preempted-boot-id"] = bootID
		}
		if _, uErr := kubeClient.CoreV1().Nodes().Update(ctx, nodeCopy, metav1.UpdateOptions{}); uErr == nil {
			c.log.Info("Cordoned GPU node via controller proxy", "node", nodeName, "preempting", preempting, "bootID", bootID)
			return nil
		} else if !apierrors.IsConflict(uErr) {
			return uErr
		}
	}
	return fmt.Errorf("conflict cordoning node %s after 3 attempts", nodeName)
}

func (c *Controller) uncordonNodeScoped(ctx context.Context, nodeName string) error {
	kubeClient := c.webhookKubeClient()
	if kubeClient == nil {
		return fmt.Errorf("kubernetes client unavailable")
	}
	for attempt := 0; attempt < 3; attempt++ {
		node, err := kubeClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			if apierrors.IsNotFound(err) {
				return nil
			}
			return err
		}
		if !node.Spec.Unschedulable {
			return nil
		}
		preemptedAt := strings.TrimSpace(node.Annotations["hibernaut.gke.io/preempted-at"])
		hasPreemptLabel := node.Labels != nil && node.Labels["hibernaut.gke.io/preempting"] == "true"
		if preemptedAt == "" && !hasPreemptLabel {
			return nil
		}
		if !isNodeReadyForUncordon(node) {
			return nil
		}
		bootID := strings.TrimSpace(node.Status.NodeInfo.BootID)
		preemptedBootID := strings.TrimSpace(node.Annotations["hibernaut.gke.io/preempted-boot-id"])
		if preemptedBootID != "" && preemptedBootID == bootID {
			return nil
		}
		if preemptedBootID == "" && preemptedAt != "" {
			if ts, pErr := time.Parse(time.RFC3339, preemptedAt); pErr == nil && c.now().Sub(ts) < 3*time.Minute {
				return nil
			}
		}
		nodeCopy := node.DeepCopy()
		nodeCopy.Spec.Unschedulable = false
		if nodeCopy.Labels != nil {
			delete(nodeCopy.Labels, "hibernaut.gke.io/preempting")
		}
		if nodeCopy.Annotations != nil {
			delete(nodeCopy.Annotations, "hibernaut.gke.io/preempted-at")
			delete(nodeCopy.Annotations, "hibernaut.gke.io/preempted-boot-id")
		}
		if _, uErr := kubeClient.CoreV1().Nodes().Update(ctx, nodeCopy, metav1.UpdateOptions{}); uErr == nil {
			c.log.Info("Uncordoned recovered GPU node via controller proxy", "node", nodeName, "newBootID", bootID, "oldBootID", preemptedBootID)
			return nil
		} else if !apierrors.IsConflict(uErr) {
			return uErr
		}
	}
	return fmt.Errorf("conflict uncordoning node %s after 3 attempts", nodeName)
}

func isHolderlessMigrationPhase(phase string) bool {
	switch strings.TrimSpace(phase) {
	case "", "Pending", "Migrating", "Migrating (ColdRestart)", "Suspended":
		return true
	default:
		return false
	}
}

func (c *Controller) claimRestoreTargetScoped(ctx context.Context, verifiedNode, ns, podName, expectedUID, smName string) (bool, error) {
	ns = strings.TrimSpace(ns)
	podName = strings.TrimSpace(podName)
	expectedUID = strings.TrimSpace(expectedUID)
	smName = strings.TrimSpace(smName)
	if ns == "" || podName == "" {
		return false, fmt.Errorf("missing pod namespace or name")
	}
	if expectedUID == "" {
		return false, newAgentActionDenial(agentActionDenyInvalidReq, "forbidden: missing expectedPodUID")
	}
	if c.isProtectedNamespace(ns) {
		return false, newAgentActionDenial(agentActionDenyPolicy, "forbidden namespace %q", ns)
	}
	kubeClient := c.webhookKubeClient()
	dynClient := c.webhookDynamicClient()
	if kubeClient == nil || dynClient == nil {
		return false, fmt.Errorf("kubernetes client unavailable")
	}
	livePod, err := kubeClient.CoreV1().Pods(ns).Get(ctx, podName, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return false, newAgentActionDenial(agentActionDenyPolicy, "forbidden: pod %s/%s not found", ns, podName)
		}
		return false, err
	}
	if string(livePod.UID) != expectedUID {
		return false, newAgentActionDenial(agentActionDenyInvalidReq, "forbidden: pod %s/%s UID %q does not match expectedPodUID %q", ns, podName, livePod.UID, expectedUID)
	}
	if isPodDisowned(livePod) ||
		livePod.Status.Phase == corev1.PodSucceeded ||
		livePod.Status.Phase == corev1.PodFailed {
		return false, newAgentActionDenial(agentActionDenyPolicy, "forbidden: pod %s/%s is disowned or terminal", ns, podName)
	}
	if strings.TrimSpace(livePod.Spec.NodeName) != verifiedNode {
		return false, newAgentActionDenial(agentActionDenyNodeScope, "forbidden: pod %s/%s is scheduled on %q, not caller node %q", ns, podName, livePod.Spec.NodeName, verifiedNode)
	}
	if !isHibernautManagedPod(livePod) {
		return false, newAgentActionDenial(agentActionDenyPolicy, "forbidden: pod %s/%s is not managed by Hibernaut", ns, podName)
	}
	target, hasTarget, _, _, _ := c.resolvePodTargetDetailed(ctx, livePod)
	if smName == "" {
		smName = strings.TrimSpace(livePod.Annotations[workload.AnnotationMigrationName])
		if smName == "" && hasTarget {
			smName = target.HibernautName
		}
	}
	if smName == "" || !podMatchesMigration(livePod, smName) {
		return false, newAgentActionDenial(agentActionDenyPolicy, "forbidden: pod %s/%s does not match Hibernaut %q", ns, podName, smName)
	}
	if hasTarget {
		var existingSM *unstructured.Unstructured
		if fetched, fErr := dynClient.Resource(hibernautGVR).Namespace(ns).Get(ctx, smName, metav1.GetOptions{}); fErr == nil {
			existingSM = fetched
		} else if !apierrors.IsNotFound(fErr) {
			return false, fErr
		}
		if _, spoofReason, ownerNotFound, vErr := c.verifyIncomingPodOwnerChainCore(ctx, target, livePod, existingSM, nil); vErr != nil {
			return false, vErr
		} else if spoofReason != "" {
			if livePod.DeletionTimestamp == nil || !ownerNotFound {
				return false, newAgentActionDenial(agentActionDenyPolicy, "forbidden: %s", spoofReason)
			}
			if fbReason, fbErr := c.verifyTerminatingMissingOwnerClaim(ctx, target, livePod, existingSM, verifiedNode, expectedUID); fbErr != nil {
				return false, fbErr
			} else if fbReason != "" {
				return false, newAgentActionDenial(agentActionDenyPolicy, "forbidden: %s (%s)", spoofReason, fbReason)
			}
		}
	}

	pods, pErr := c.listPodsForMigrationReadOnly(ctx, ns, smName)
	if pErr != nil {
		return false, pErr
	}
	hasOtherReachableLivePod := false
	for _, p := range pods {
		if p == nil || p.UID == livePod.UID {
			continue
		}
		if p.DeletionTimestamp != nil ||
			isPodDisowned(p) ||
			p.Status.Phase == corev1.PodSucceeded ||
			p.Status.Phase == corev1.PodFailed {
			continue
		}
		if !podMatchesMigration(p, smName) {
			continue
		}
		pNode := strings.TrimSpace(p.Spec.NodeName)
		// Claimant must be the newest live non-terminating matching pod (including unscheduled
		// Pending replacements); if livePod itself is already terminating (for example a Hop 1
		// preemption within 2s of pod start), any non-terminating replacement pod supersedes it.
		if livePod.DeletionTimestamp != nil || p.CreationTimestamp.After(livePod.CreationTimestamp.Time) {
			return false, newAgentActionDenial(agentActionDenyFenced, "forbidden: pod %s/%s is superseded by newer live pod %s on %q", ns, podName, p.Name, pNode)
		}
		if pNode != "" && c.isNodeReachableForRunningPod(ctx, pNode, 20*time.Second) {
			hasOtherReachableLivePod = true
		}
	}
	isOtherActivePodLive := func(curActivePod, curActivePodUID string) bool {
		if curActivePod == "" && curActivePodUID == "" {
			return false
		}
		checkPod := func(p *corev1.Pod) bool {
			if p == nil || p.UID == livePod.UID {
				return false
			}
			if curActivePodUID != "" && string(p.UID) != curActivePodUID {
				return false
			}
			if curActivePod != "" && p.Name != curActivePod {
				return false
			}
			if p.DeletionTimestamp != nil || isPodDisowned(p) || p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed {
				return false
			}
			pNode := strings.TrimSpace(p.Spec.NodeName)
			if pNode == "" {
				return true
			}
			return c.isNodeReachableForRunningPod(ctx, pNode, 20*time.Second)
		}
		for _, p := range pods {
			if checkPod(p) {
				return true
			}
		}
		if curActivePod != "" && curActivePod != livePod.Name {
			p, gErr := kubeClient.CoreV1().Pods(ns).Get(ctx, curActivePod, metav1.GetOptions{})
			if gErr != nil {
				if apierrors.IsNotFound(gErr) {
					return false
				}
				return true
			}
			return checkPod(p)
		}
		return false
	}
	liveRestored := livePod.Annotations["hibernaut.gke.io/restored"] == "true"
	liveColdRestarted := livePod.Annotations["hibernaut.gke.io/cold-restarted"] == "true"
	liveIsUnrestoredRestoringPod := podRestoreFromSnapshotID(livePod) != "" && !liveRestored && !liveColdRestarted

	for attempt := 0; attempt < 3; attempt++ {
		sm, gErr := dynClient.Resource(hibernautGVR).Namespace(ns).Get(ctx, smName, metav1.GetOptions{})
		if gErr != nil {
			if apierrors.IsNotFound(gErr) {
				return true, nil
			}
			return false, gErr
		}
		curPhase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
		curInProg, _, _ := unstructured.NestedString(sm.Object, "status", "inProgressSnapshotID")
		curCurrent, _, _ := unstructured.NestedString(sm.Object, "status", "currentNode")
		curTarget, _, _ := unstructured.NestedString(sm.Object, "status", "targetNode")
		curActivePod, _, _ := unstructured.NestedString(sm.Object, "status", "activePod")
		curActivePodUID, _, _ := unstructured.NestedString(sm.Object, "status", "activePodUID")
		curLastSnap, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotID")
		curKueueEvicted, _, _ := unstructured.NestedBool(sm.Object, "status", "kueueEvicted")
		curPhase = strings.TrimSpace(curPhase)
		curInProg = strings.TrimSpace(curInProg)
		curCurrent = strings.TrimSpace(curCurrent)
		curTarget = strings.TrimSpace(curTarget)
		curActivePod = strings.TrimSpace(curActivePod)
		curActivePodUID = strings.TrimSpace(curActivePodUID)
		curLastSnap = strings.TrimSpace(curLastSnap)

		if curPhase == "Completed" || curPhase == "Failed" {
			return false, newAgentActionDenial(agentActionDenyPolicy, "forbidden: Hibernaut %s/%s is in terminal phase %q", ns, smName, curPhase)
		}
		if livePod.DeletionTimestamp != nil {
			matchesActive := (curActivePodUID != "" && string(livePod.UID) == curActivePodUID && (curActivePod == "" || livePod.Name == curActivePod)) ||
				(curActivePodUID == "" && curActivePod != "" && livePod.Name == curActivePod)
			hop1Initial := (curPhase == "" || curPhase == "Pending") &&
				curCurrent == "" && curTarget == "" && curActivePod == "" && curActivePodUID == "" && curLastSnap == ""
			// During Kueue priority preemption/suspension, hibernaut-controller can reflect
			// status.kueueEvicted=true, status.phase="Suspended", and cleared currentNode/targetNode
			// before the evicted Pod's preStop capture writes Snapshotting or commits lastSnapshotID.
			// Allow ONLY the evicted activePod (or a Hop-1 unstamped Pod) to claim targetNode while
			// no node holds the CR and no newer live Pod exists (enforced above).
			kueueEvictionCapture := curPhase == "Suspended" && curKueueEvicted &&
				curCurrent == "" && curTarget == "" &&
				(matchesActive || (curActivePod == "" && curActivePodUID == "" && curLastSnap == ""))
			switch curPhase {
			case "Migrating", "Migrating (ColdRestart)", "Restoring", "Failed", "Completed":
				return false, newAgentActionDenial(agentActionDenyPolicy, "forbidden: terminating pod %s/%s cannot claim Hibernaut %s/%s in phase %q", ns, podName, ns, smName, curPhase)
			case "Suspended":
				if !kueueEvictionCapture {
					return false, newAgentActionDenial(agentActionDenyPolicy, "forbidden: terminating pod %s/%s cannot claim Hibernaut %s/%s in phase %q", ns, podName, ns, smName, curPhase)
				}
			}
			allowTerminatingClaim := curCurrent == verifiedNode ||
				(matchesActive && (curCurrent == "" || curCurrent == verifiedNode)) ||
				hop1Initial ||
				kueueEvictionCapture
			if !allowTerminatingClaim {
				return false, newAgentActionDenial(agentActionDenyFenced, "forbidden: terminating pod %s/%s on %q cannot claim Hibernaut %s/%s (phase=%q currentNode=%q targetNode=%q activePod=%q)", ns, podName, verifiedNode, ns, smName, curPhase, curCurrent, curTarget, curActivePod)
			}
		} else {
			nodeAlreadyAssigned := curCurrent == verifiedNode || curTarget == verifiedNode
			if (curPhase == "Migrating" || curPhase == "Suspended" || curPhase == "Restoring") &&
				(curLastSnap != "" || curInProg != "") &&
				!liveIsUnrestoredRestoringPod && !nodeAlreadyAssigned {
				return false, newAgentActionDenial(agentActionDenyPolicy, "forbidden: pod %s/%s is not an unrestored restoring pod and cannot claim Hibernaut %s/%s in phase %q with active snapshot state", ns, podName, ns, smName, curPhase)
			}
			if curPhase == "Migrating (ColdRestart)" && (liveRestored || liveColdRestarted) && !nodeAlreadyAssigned {
				return false, newAgentActionDenial(agentActionDenyPolicy, "forbidden: already-restored or cold-restarted pod %s/%s cannot claim Hibernaut %s/%s in phase %q", ns, podName, ns, smName, curPhase)
			}
			activePodMismatch := (curActivePodUID != "" && string(livePod.UID) != curActivePodUID) ||
				(curActivePod != "" && livePod.Name != curActivePod)
			switch curPhase {
			case "Running", "Running (ColdRestart)", "Resumed", "Restoring", "Pending":
				if activePodMismatch && isOtherActivePodLive(curActivePod, curActivePodUID) {
					return false, newAgentActionDenial(agentActionDenyFenced, "forbidden: Hibernaut %s/%s is actively owned by pod %s (uid=%s) in phase %q", ns, smName, curActivePod, curActivePodUID, curPhase)
				}
			}
		}
		activeParallelSnap := false
		if curPhase == "Snapshotting" && curInProg != "" {
			if dl, hasDL := effectiveCaptureWatchdogDeadline(sm, 155*time.Second); !hasDL || c.now().Before(dl) {
				activeParallelSnap = true
			}
		}
		if curTarget == verifiedNode && (activeParallelSnap || curCurrent == "" || curCurrent == verifiedNode) {
			c.persistAuthorizedGCOnHibernautWithClient(ctx, dynClient, ns, smName, verifiedNode, podRestoreFromSnapshotID(livePod))
			return false, nil
		}
		targetAssignedToReachableOther := curTarget != "" && curTarget != verifiedNode &&
			hasOtherReachableLivePod && c.isNodeReachableForRunningPod(ctx, curTarget, 20*time.Second)
		holderless := (curCurrent == "" && curTarget == "") || (isHolderlessMigrationPhase(curPhase) && !targetAssignedToReachableOther)
		if !holderless && hasOtherReachableLivePod && curCurrent != verifiedNode && curTarget != verifiedNode {
			return false, newAgentActionDenial(agentActionDenyFenced, "forbidden: Hibernaut %s/%s is actively held in phase %q (currentNode=%q targetNode=%q)", ns, smName, curPhase, curCurrent, curTarget)
		}
		status, _, _ := unstructured.NestedMap(sm.Object, "status")
		if status == nil {
			status = make(map[string]interface{})
		}
		status["targetNode"] = verifiedNode
		// Keep currentNode intact during an active Snapshotting window so the streaming
		// source node retains VAP status write authorization to commit inProgressSnapshotID.
		if !activeParallelSnap && curCurrent != "" && curCurrent != verifiedNode {
			status["currentNode"] = ""
		}
		_ = unstructured.SetNestedMap(sm.Object, status, "status")
		if _, uErr := dynClient.Resource(hibernautGVR).Namespace(ns).UpdateStatus(ctx, sm, metav1.UpdateOptions{}); uErr == nil {
			c.persistAuthorizedGCOnHibernautWithClient(ctx, dynClient, ns, smName, verifiedNode, podRestoreFromSnapshotID(livePod))
			return false, nil
		} else if !apierrors.IsConflict(uErr) {
			return false, uErr
		}
	}
	return false, fmt.Errorf("conflict claiming restore targetNode on %s/%s", ns, smName)
}

// verifyTerminatingMissingOwnerClaim allows a terminating managed Pod to claim targetNode
// when its live root owner returned NotFound (for example during MultiKueue mirror deletion),
// failing closed unless existingSM matches target, direct controller ownerReference UID,
// activePodUID (when set), and specFingerprint.
func verifyTerminatingMissingOwnerClaim(
	target workload.Target,
	livePod *corev1.Pod,
	existingSM *unstructured.Unstructured,
	expectedUID string,
) string {
	if livePod == nil || livePod.DeletionTimestamp == nil {
		return "pod is not terminating"
	}
	if existingSM == nil {
		return "Hibernaut CR not found"
	}
	podRef, ok := workload.FindControllerOwnerRef(livePod, target.WorkloadKind)
	if !ok || podRef.Name != target.WorkloadName || podRef.UID == "" {
		return fmt.Sprintf("pod is missing controller OwnerReference UID for %s %q", target.WorkloadKind, target.WorkloadName)
	}
	specKind, _, _ := unstructured.NestedString(existingSM.Object, "spec", "workloadKind")
	specName, _, _ := unstructured.NestedString(existingSM.Object, "spec", "workloadName")
	if specKind != target.WorkloadKind || specName != target.WorkloadName {
		return fmt.Sprintf("Hibernaut %s/%s target %s/%s does not match %s/%s", target.Namespace, existingSM.GetName(), specKind, specName, target.WorkloadKind, target.WorkloadName)
	}
	if activeUID, _, _ := unstructured.NestedString(existingSM.Object, "status", "activePodUID"); strings.TrimSpace(activeUID) != "" && strings.TrimSpace(activeUID) != expectedUID {
		return fmt.Sprintf("Hibernaut %s/%s is bound to activePodUID %q", target.Namespace, existingSM.GetName(), strings.TrimSpace(activeUID))
	}
	if mismatch := verifyPodMatchesTemplateAndCR(target, livePod, nil, existingSM, true); mismatch != "" {
		return mismatch
	}
	matchedOwner := false
	for _, ref := range existingSM.GetOwnerReferences() {
		if ref.UID == "" {
			continue
		}
		if ref.Kind == target.WorkloadKind && ref.Name == target.WorkloadName && ref.UID == podRef.UID {
			matchedOwner = true
			continue
		}
		return fmt.Sprintf("Hibernaut %s/%s ownerReference %s/%s (%s) does not match pod owner UID %q", target.Namespace, existingSM.GetName(), ref.Kind, ref.Name, ref.UID, podRef.UID)
	}
	if !matchedOwner {
		return fmt.Sprintf("Hibernaut %s/%s lacks matching ownerReference to %s %s (%s)", target.Namespace, existingSM.GetName(), target.WorkloadKind, target.WorkloadName, podRef.UID)
	}
	return ""
}

// verifyTerminatingMissingOwnerClaim checks injected-pod status, delegates to the direct
// ownerReference check when existingSM is present, and otherwise allows a terminating Pod
// only when an active cross-cluster gang record binds its UID, node, and generation.
func (c *Controller) verifyTerminatingMissingOwnerClaim(
	ctx context.Context,
	target workload.Target,
	livePod *corev1.Pod,
	existingSM *unstructured.Unstructured,
	verifiedNode, expectedUID string,
) (string, error) {
	if livePod == nil || livePod.DeletionTimestamp == nil {
		return "pod is not terminating", nil
	}
	if livePod.Annotations == nil || livePod.Annotations["hibernaut.gke.io/injected"] != "true" || livePod.Annotations["hibernaut.gke.io/bypassed"] == "true" {
		return "pod is not an injected Hibernaut pod", nil
	}
	var podRefUID types.UID
	if target.WorkloadKind != workload.KindJobSet && target.WorkloadKind != workload.KindRayJob {
		podRef, ok := workload.FindControllerOwnerRef(livePod, target.WorkloadKind)
		if !ok || podRef.Name != target.WorkloadName || podRef.UID == "" {
			return fmt.Sprintf("pod is missing controller OwnerReference UID for %s %q", target.WorkloadKind, target.WorkloadName), nil
		}
		podRefUID = podRef.UID
	}
	if existingSM != nil {
		checkSMHeader := func() string {
			specKind, _, _ := unstructured.NestedString(existingSM.Object, "spec", "workloadKind")
			specName, _, _ := unstructured.NestedString(existingSM.Object, "spec", "workloadName")
			if specKind != target.WorkloadKind || specName != target.WorkloadName {
				return fmt.Sprintf("Hibernaut %s/%s target %s/%s does not match %s/%s", target.Namespace, existingSM.GetName(), specKind, specName, target.WorkloadKind, target.WorkloadName)
			}
			if activeUID, _, _ := unstructured.NestedString(existingSM.Object, "status", "activePodUID"); strings.TrimSpace(activeUID) != "" && strings.TrimSpace(activeUID) != expectedUID {
				return fmt.Sprintf("Hibernaut %s/%s is bound to activePodUID %q", target.Namespace, existingSM.GetName(), strings.TrimSpace(activeUID))
			}
			return verifyPodMatchesTemplateAndCR(target, livePod, nil, existingSM, true)
		}
		if target.WorkloadKind == workload.KindJobSet {
			if reason := checkSMHeader(); reason != "" {
				return reason, nil
			}
			var childJSUID types.UID
			for _, ref := range existingSM.GetOwnerReferences() {
				if ref.UID == "" {
					continue
				}
				if ref.Kind != workload.KindJobSet || ref.Name != target.WorkloadName {
					return fmt.Sprintf("Hibernaut %s/%s ownerReference %s/%s (%s) does not match JobSet target", target.Namespace, existingSM.GetName(), ref.Kind, ref.Name, ref.UID), nil
				}
				childJSUID = ref.UID
			}
			return c.verifyTerminatingCrossClusterGangMember(ctx, target, livePod, childJSUID, verifiedNode, expectedUID)
		}
		if target.WorkloadKind == workload.KindRayJob {
			if !c.multiNodeRayConfigured() {
				return "Ray multi-node support is inactive", nil
			}
			if reason := checkSMHeader(); reason != "" {
				return reason, nil
			}
			var rayJobUID types.UID
			for _, ref := range existingSM.GetOwnerReferences() {
				if ref.UID == "" {
					continue
				}
				if ref.Kind != workload.KindRayJob || ref.Name != target.WorkloadName {
					return fmt.Sprintf("Hibernaut %s/%s ownerReference %s/%s (%s) does not match RayJob target", target.Namespace, existingSM.GetName(), ref.Kind, ref.Name, ref.UID), nil
				}
				rayJobUID = ref.UID
			}
			if rayJobUID == "" {
				return fmt.Sprintf("Hibernaut %s/%s lacks matching ownerReference to %s %s", target.Namespace, existingSM.GetName(), workload.KindRayJob, target.WorkloadName), nil
			}
			rj, rErr := (controllerGangReader{c: c}).GetRayJob(ctx, target.Namespace, target.WorkloadName, rayJobUID)
			if rErr != nil && !apierrors.IsNotFound(rErr) && !meta.IsNoMatchError(rErr) {
				return "", rErr
			}
			if rj != nil && rj.GetDeletionTimestamp() == nil && rj.GetUID() == rayJobUID {
				if !isStampedGangPod(livePod) && workload.IsStampedRayHeadSlotPod(livePod) &&
					livePod.Annotations["hibernaut.gke.io/bypassed"] != "true" {
					if layout, _ := gang.InspectZeroWorkerRayJob(rj, labelEnabled); layout != nil {
						if activeUID, _, _ := unstructured.NestedString(existingSM.Object, "status", "activePodUID"); strings.TrimSpace(activeUID) == expectedUID {
							return "", nil
						}
					}
				}
				return c.verifyTerminatingLiveRayJobGangMember(ctx, target, livePod, rayJobUID, verifiedNode, expectedUID)
			}
			rjTerminating := rj != nil && rj.GetDeletionTimestamp() != nil && rj.GetUID() == rayJobUID
			rjMissing := rj == nil && (rErr == nil || apierrors.IsNotFound(rErr))
			if (rjTerminating || rjMissing) &&
				!isStampedGangPod(livePod) &&
				workload.IsStampedRayHeadSlotPod(livePod) &&
				livePod.Annotations["hibernaut.gke.io/bypassed"] != "true" &&
				expectedUID != "" &&
				(verifiedNode == "" || strings.TrimSpace(livePod.Spec.NodeName) == verifiedNode) &&
				(smIsCrossCluster(existingSM) || hasCrossClusterMetadata(existingSM.GetLabels(), existingSM.GetAnnotations())) {
				activeUID, _, _ := unstructured.NestedString(existingSM.Object, "status", "activePodUID")
				specFP, _, _ := unstructured.NestedString(existingSM.Object, "spec", "specFingerprint")
				if strings.TrimSpace(activeUID) == expectedUID && strings.TrimSpace(specFP) != "" {
					if rjTerminating {
						if layout, _ := gang.InspectZeroWorkerRayJob(rj, labelEnabled); layout != nil {
							return "", nil
						}
					} else if rcRef, hasRC := workload.FindControllerOwnerRef(livePod, workload.KindRayCluster); hasRC && rcRef.UID != "" {
						rc, rcErr := (controllerGangReader{c: c}).GetRayCluster(ctx, target.Namespace, rcRef.Name, rcRef.UID)
						if rcErr != nil && !apierrors.IsNotFound(rcErr) && !meta.IsNoMatchError(rcErr) {
							return "", rcErr
						}
						if rc == nil || apierrors.IsNotFound(rcErr) || meta.IsNoMatchError(rcErr) {
							return "", nil
						}
						if rc.GetUID() == rcRef.UID {
							if rcOwner, hasOwner := findControllerOwnerRefInSlice(rc.GetOwnerReferences(), workload.KindRayJob); hasOwner &&
								rcOwner.Name == target.WorkloadName && rcOwner.UID == rayJobUID {
								return "", nil
							}
						}
					}
				}
			}
			return c.verifyTerminatingCrossClusterGangMember(ctx, target, livePod, rayJobUID, verifiedNode, expectedUID)
		}
		if target.WorkloadKind == workload.KindStatefulSet {
			if lwsRef, hasLWSRef := controllerLWSOwnerRef(existingSM); hasLWSRef {
				if !c.multiNodeConfigured() {
					return "multi-node gang mode is inactive", nil
				}
				if reason := checkSMHeader(); reason != "" {
					return reason, nil
				}
				if strings.TrimSpace(livePod.Labels[workload.LabelLWSName]) != lwsRef.Name {
					return fmt.Sprintf("Hibernaut %s/%s ownerReference %s/%s does not match pod LeaderWorkerSet label", target.Namespace, existingSM.GetName(), lwsRef.Kind, lwsRef.Name), nil
				}
				if lwsRef.UID == "" {
					return fmt.Sprintf("Hibernaut %s/%s lacks LeaderWorkerSet ownerReference UID for %s", target.Namespace, existingSM.GetName(), lwsRef.Name), nil
				}
				lws, lErr := (controllerGangReader{c: c}).GetLWS(ctx, target.Namespace, lwsRef.Name, lwsRef.UID)
				if lErr != nil && !apierrors.IsNotFound(lErr) && !meta.IsNoMatchError(lErr) {
					return "", lErr
				}
				if lws != nil && lws.GetDeletionTimestamp() == nil && lws.GetUID() == lwsRef.UID {
					if activeUID, _, _ := unstructured.NestedString(existingSM.Object, "status", "activePodUID"); strings.TrimSpace(activeUID) == expectedUID {
						return "", nil
					}
					return c.verifyTerminatingLiveLWSGangMember(ctx, target, livePod, lwsRef, verifiedNode, expectedUID)
				}
				return c.verifyTerminatingCrossClusterGangMemberWithLWSRoot(ctx, target, livePod, lwsRef.UID, lwsRef.UID, verifiedNode, expectedUID)
			}
		}
		return verifyTerminatingMissingOwnerClaim(target, livePod, existingSM, expectedUID), nil
	}
	return c.verifyTerminatingCrossClusterGangMember(ctx, target, livePod, podRefUID, verifiedNode, expectedUID)
}

func (c *Controller) verifyTerminatingLiveRayJobGangMember(
	ctx context.Context,
	target workload.Target,
	livePod *corev1.Pod,
	rayJobUID types.UID,
	verifiedNode, expectedUID string,
) (string, error) {
	if !c.multiNodeRayConfigured() {
		return "Ray multi-node support is inactive", nil
	}
	if livePod.Annotations == nil || livePod.Annotations["hibernaut.gke.io/injected"] != "true" || livePod.Annotations["hibernaut.gke.io/bypassed"] == "true" {
		return "pod is not an injected Hibernaut pod", nil
	}
	gangID := strings.TrimSpace(livePod.Annotations[gang.AnnGangID])
	if gangID == "" {
		return "pod is missing gang-id annotation", nil
	}
	idx, idxErr := strconv.Atoi(strings.TrimSpace(livePod.Annotations[gang.AnnGangIndex]))
	if idxErr != nil {
		return "pod has invalid gang-index annotation", nil
	}
	podGen, genErr := strconv.ParseUint(strings.TrimSpace(livePod.Annotations[gang.AnnGangGen]), 10, 64)
	if genErr != nil || podGen == 0 {
		return "pod has invalid gang-gen annotation", nil
	}
	rec, err := c.getGangRecord(ctx, types.UID(gangID))
	if err != nil {
		return "", err
	}
	if rec == nil || rec.Namespace != target.Namespace || rec.RootKind != workload.KindRayJob || rec.RootName != target.WorkloadName || rec.RootUID != string(rayJobUID) {
		return "no matching active RayJob gang record", nil
	}
	if rec.Gen == 0 || podGen != rec.Gen {
		return "pod gang generation does not match active RayJob gang record", nil
	}
	if idx < 0 || idx >= rec.Size {
		return "pod gang index out of range", nil
	}
	m := rec.Members[idx]
	if m == nil || m.PodUID != expectedUID || m.NodeName == "" || m.NodeName != verifiedNode {
		return "terminating pod is not bound to active RayJob gang member", nil
	}
	rcRef, hasRC := workload.FindControllerOwnerRef(livePod, workload.KindRayCluster)
	if !hasRC || rcRef.UID == "" || !matchesRayRecordChildCluster(rec, strings.TrimSpace(livePod.Labels[workload.LabelRayCluster]), rcRef.UID) {
		return "terminating RayJob pod RayCluster owner does not match active gang record", nil
	}
	return "", nil
}

func (c *Controller) verifyTerminatingLiveLWSGangMember(
	ctx context.Context,
	target workload.Target,
	livePod *corev1.Pod,
	lwsRef metav1.OwnerReference,
	verifiedNode, expectedUID string,
) (string, error) {
	if !c.multiNodeConfigured() {
		return "multi-node gang mode is inactive", nil
	}
	if livePod.Annotations == nil || livePod.Annotations["hibernaut.gke.io/injected"] != "true" || livePod.Annotations["hibernaut.gke.io/bypassed"] == "true" {
		return "pod is not an injected Hibernaut pod", nil
	}
	gangID := strings.TrimSpace(livePod.Annotations[gang.AnnGangID])
	if gangID == "" {
		return "pod is missing gang-id annotation", nil
	}
	idx, idxErr := strconv.Atoi(strings.TrimSpace(livePod.Annotations[gang.AnnGangIndex]))
	if idxErr != nil {
		return "pod has invalid gang-index annotation", nil
	}
	podGen, genErr := strconv.ParseUint(strings.TrimSpace(livePod.Annotations[gang.AnnGangGen]), 10, 64)
	if genErr != nil || podGen == 0 {
		return "pod has invalid gang-gen annotation", nil
	}
	rec, err := c.getGangRecord(ctx, types.UID(gangID))
	if err != nil {
		return "", err
	}
	if rec == nil || rec.Namespace != target.Namespace || rec.RootKind != workload.KindLWS ||
		rec.RootName != lwsRef.Name || rec.RootUID != string(lwsRef.UID) || rec.GroupIndex == nil {
		return "no matching active LeaderWorkerSet gang record", nil
	}
	if gang.LWSGroupGangID(lwsRef.UID, *rec.GroupIndex) != types.UID(gangID) {
		return "LeaderWorkerSet gang record group identity mismatch", nil
	}
	workerSTS := fmt.Sprintf("%s-%d", rec.RootName, *rec.GroupIndex)
	if target.WorkloadName != rec.RootName && target.WorkloadName != workerSTS {
		return "LeaderWorkerSet gang record group index mismatch", nil
	}
	if rec.Gen == 0 || podGen != rec.Gen {
		return "pod gang generation does not match active LeaderWorkerSet gang record", nil
	}
	if idx < 0 || idx >= rec.Size {
		return "pod gang index out of range", nil
	}
	m := rec.Members[idx]
	if m == nil || m.PodUID != expectedUID || m.NodeName == "" || m.NodeName != verifiedNode {
		return "terminating pod is not bound to active LeaderWorkerSet gang member", nil
	}
	return "", nil
}

func (c *Controller) verifyTerminatingCrossClusterGangMember(
	ctx context.Context,
	target workload.Target,
	livePod *corev1.Pod,
	wantRootUID types.UID,
	verifiedNode, expectedUID string,
) (string, error) {
	return c.verifyTerminatingCrossClusterGangMemberWithLWSRoot(ctx, target, livePod, wantRootUID, "", verifiedNode, expectedUID)
}

func (c *Controller) verifyTerminatingCrossClusterGangMemberWithLWSRoot(
	ctx context.Context,
	target workload.Target,
	livePod *corev1.Pod,
	wantRootUID types.UID,
	wantLWSRootUID types.UID,
	verifiedNode, expectedUID string,
) (string, error) {
	if !c.multiNodeConfigured() {
		return "Hibernaut CR not found and multi-node gang mode is inactive", nil
	}
	if livePod.Annotations == nil || livePod.Annotations["hibernaut.gke.io/injected"] != "true" || livePod.Annotations["hibernaut.gke.io/bypassed"] == "true" {
		return "pod is not an injected Hibernaut pod", nil
	}
	gangID := strings.TrimSpace(livePod.Annotations[gang.AnnGangID])
	if gangID == "" {
		return "pod is missing gang-id annotation", nil
	}
	idx, idxErr := strconv.Atoi(strings.TrimSpace(livePod.Annotations[gang.AnnGangIndex]))
	if idxErr != nil {
		return "pod has invalid gang-index annotation", nil
	}
	podGen, genErr := strconv.ParseUint(strings.TrimSpace(livePod.Annotations[gang.AnnGangGen]), 10, 64)
	if genErr != nil || podGen == 0 {
		return "pod has invalid gang-gen annotation", nil
	}
	cur, err := c.getGangRecord(ctx, types.UID(gangID))
	if err != nil {
		return "", err
	}
	if cur == nil || !cur.CrossCluster {
		return "no active cross-cluster gang record", nil
	}
	if !matchesCrossClusterGangTarget(cur, target, livePod, wantRootUID) {
		return "cross-cluster gang record identity mismatch", nil
	}
	if wantLWSRootUID != "" && (cur.RootKind != workload.KindLWS || cur.RootUID != string(wantLWSRootUID)) {
		return "cross-cluster gang record LeaderWorkerSet UID mismatch", nil
	}
	if cur.Gen == 0 || podGen > cur.Gen {
		return "pod gang generation exceeds active gang record", nil
	}
	if podGen != cur.Gen {
		return "pod gang generation does not match active gang record", nil
	}
	switch cur.Phase {
	case gang.PhaseRunning, gang.PhaseQuiescing, gang.PhaseCutting, gang.PhaseEscalating:
	case gang.PhaseHoldM1:
		if !gang.IsHoldM1Active(cur, c.now()) {
			return "cross-cluster gang HoldM1 deadline expired", nil
		}
	default:
		return fmt.Sprintf("cross-cluster gang phase %s does not permit terminating root-deleted claim", cur.Phase), nil
	}
	if idx < 0 || idx >= cur.Size {
		return "pod gang index out of range", nil
	}
	m := cur.Members[idx]
	if m == nil || m.PodUID != expectedUID || m.NodeName == "" || m.NodeName != verifiedNode {
		return "terminating pod is not bound to active cross-cluster gang member", nil
	}
	return "", nil
}

func matchesCrossClusterGangTarget(cur *gang.Record, target workload.Target, livePod *corev1.Pod, wantOwnerUID types.UID) bool {
	if cur == nil || livePod == nil || cur.Namespace != livePod.Namespace {
		return false
	}
	switch cur.RootKind {
	case workload.KindTrainJob:
		wantJS := cmp.Or(cur.ChildRootName, cur.RootName)
		if target.WorkloadKind != workload.KindJobSet || target.WorkloadName != wantJS {
			return false
		}
		if wantOwnerUID != "" && cur.ChildRootUID != "" && string(wantOwnerUID) != cur.ChildRootUID {
			return false
		}
		return true
	case workload.KindLWS:
		if target.WorkloadKind != workload.KindStatefulSet || cur.GroupIndex == nil {
			return false
		}
		if strings.TrimSpace(livePod.Labels[workload.LabelLWSName]) != cur.RootName {
			return false
		}
		workerSTS := fmt.Sprintf("%s-%d", cur.RootName, *cur.GroupIndex)
		return target.WorkloadName == cur.RootName || target.WorkloadName == workerSTS
	default:
		if cur.RootKind != target.WorkloadKind || cur.RootName != target.WorkloadName {
			return false
		}
		if wantOwnerUID != "" && cur.ID != string(wantOwnerUID) {
			return false
		}
		return true
	}
}

var disownWatchFlushDelay = 150 * time.Millisecond

func sleepDisownWatchFlush(ctx context.Context) {
	d := disownWatchFlushDelay
	if d <= 0 {
		return
	}
	if ctx == nil {
		time.Sleep(d)
		return
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
	}
}

func wakeParentBatchJobAfterDisown(ctx context.Context, log logr.Logger, kubeClient kubernetes.Interface, ns, jobName, podName string) {
	jobName = strings.TrimSpace(jobName)
	podName = strings.TrimSpace(podName)
	if kubeClient == nil || ns == "" || jobName == "" || podName == "" {
		return
	}
	patchObj := map[string]interface{}{
		"metadata": map[string]interface{}{
			"annotations": map[string]string{
				workload.AnnotationLastDisownedPod: podName,
			},
		},
	}
	patchBytes, err := json.Marshal(patchObj)
	if err != nil {
		log.Error(err, "Failed to marshal parent Job wake patch after disown", "namespace", ns, "job", jobName, "pod", podName)
		return
	}
	patchCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	if _, err := kubeClient.BatchV1().Jobs(ns).Patch(patchCtx, jobName, types.MergePatchType, patchBytes, metav1.PatchOptions{}); err != nil && !apierrors.IsNotFound(err) {
		log.Error(err, "Failed to patch parent Job wake annotation after disown", "namespace", ns, "job", jobName, "pod", podName)
	}
}

func (c *Controller) disownPodScoped(ctx context.Context, verifiedNode, ns, podName, expectedUID string, deleteAfter bool) (bool, error) {
	ns = strings.TrimSpace(ns)
	podName = strings.TrimSpace(podName)
	expectedUID = strings.TrimSpace(expectedUID)
	if ns == "" || podName == "" {
		return false, fmt.Errorf("missing pod namespace or name")
	}
	if expectedUID == "" {
		return false, newAgentActionDenial(agentActionDenyInvalidReq, "forbidden: missing expectedPodUID")
	}
	if c.isProtectedNamespace(ns) {
		return false, newAgentActionDenial(agentActionDenyPolicy, "forbidden namespace %q", ns)
	}
	kubeClient := c.webhookKubeClient()
	if kubeClient == nil {
		return false, fmt.Errorf("kubernetes client unavailable")
	}
	var (
		targetUID       types.UID
		parentJobName   string
		wokeParentJob   bool
		disownedOK      bool
		didDisownMutate bool
		resolvedMigName string
		restoreSnapID   string
	)
	for attempt := 0; attempt < 3; attempt++ {
		livePod, err := kubeClient.CoreV1().Pods(ns).Get(ctx, podName, metav1.GetOptions{})
		if err != nil {
			if apierrors.IsNotFound(err) {
				if parentJobName != "" && !wokeParentJob {
					wakeParentBatchJobAfterDisown(ctx, c.log, kubeClient, ns, parentJobName, podName)
				}
				return true, nil
			}
			return false, err
		}
		if strings.TrimSpace(livePod.Spec.NodeName) != verifiedNode {
			return false, newAgentActionDenial(agentActionDenyNodeScope, "forbidden: pod %s/%s is scheduled on %q, not caller node %q", ns, podName, livePod.Spec.NodeName, verifiedNode)
		}
		if expectedUID != "" && string(livePod.UID) != expectedUID {
			return true, nil
		}
		if livePod.Status.Phase == corev1.PodSucceeded {
			return false, newAgentActionDenial(agentActionDenyPolicy, "forbidden: pod %s/%s has already succeeded", ns, podName)
		}
		if !isHibernautManagedPod(livePod) && livePod.Annotations[workload.AnnotationDisownedOnPreemption] != "true" {
			return false, newAgentActionDenial(agentActionDenyPolicy, "forbidden: pod %s/%s is not managed by Hibernaut", ns, podName)
		}
		if t, ok, _, _, _ := c.resolvePodTargetDetailed(ctx, livePod); ok && t.FixedPodIdentity {
			// FixedPodIdentity pods (opt-in StatefulSet) must NEVER
			// be disowned, because their controllers recreate <name>-<ordinal> only after the
			// owned Pod is deleted.
			if !deleteAfter {
				return true, nil
			}
			return c.deleteFixedIdentityPodScoped(ctx, verifiedNode, ns, podName, expectedUID)
		}
		targetUID = livePod.UID
		if jn := workload.ParentBatchJobName(livePod); jn != "" {
			parentJobName = jn
		}
		if restoreSnapID == "" {
			restoreSnapID = podRestoreFromSnapshotID(livePod)
		}

		// Phase 1: Strip OwnerReferences and controller-tracking labels
		// while preserving "batch.kubernetes.io/job-tracking" so kube-apiserver never deletes
		// an exited terminating Pod atomically inside Update without emitting MODIFIED.
		if livePod.Annotations == nil {
			livePod.Annotations = make(map[string]string)
		}
		annChanged := false
		if t, ok, _, _, _ := c.resolvePodTargetDetailed(ctx, livePod); ok && t.HibernautName != "" {
			resolvedMigName = t.HibernautName
			if livePod.Annotations[workload.AnnotationOriginalMigration] != t.HibernautName {
				livePod.Annotations[workload.AnnotationOriginalMigration] = t.HibernautName
				annChanged = true
			}
		} else if fallbackMig := cmp.Or(
			strings.TrimSpace(livePod.Annotations[workload.AnnotationOriginalMigration]),
			strings.TrimSpace(livePod.Annotations[workload.AnnotationMigrationName]),
			strings.TrimSpace(livePod.Labels[workload.LabelMigration]),
			strings.TrimSpace(parentJobName),
		); fallbackMig != "" {
			resolvedMigName = fallbackMig
		}
		if livePod.Annotations[workload.AnnotationDisownedOnPreemption] != "true" {
			livePod.Annotations[workload.AnnotationDisownedOnPreemption] = "true"
			annChanged = true
		}
		if _, hasReason := livePod.Annotations[workload.AnnotationDisownedReason]; hasReason {
			delete(livePod.Annotations, workload.AnnotationDisownedReason)
			annChanged = true
		}
		strippedChanged, hadJobTracking := workload.StripControllerOwnershipKeepFinalizers(livePod)
		phase1Updated := false
		if annChanged || strippedChanged {
			updatedPod, uErr := kubeClient.CoreV1().Pods(ns).Update(ctx, livePod, metav1.UpdateOptions{})
			if uErr != nil {
				if apierrors.IsNotFound(uErr) {
					if parentJobName != "" && !wokeParentJob {
						wakeParentBatchJobAfterDisown(ctx, c.log, kubeClient, ns, parentJobName, podName)
					}
					return true, nil
				}
				if apierrors.IsConflict(uErr) {
					continue
				}
				return false, uErr
			}
			if updatedPod != nil {
				livePod = updatedPod
			}
			phase1Updated = true
		}

		if parentJobName != "" && !wokeParentJob {
			wakeParentBatchJobAfterDisown(ctx, c.log, kubeClient, ns, parentJobName, podName)
			wokeParentJob = true
		}
		if phase1Updated && hadJobTracking && livePod.DeletionTimestamp != nil {
			sleepDisownWatchFlush(ctx)
		}

		// Phase 2: Remove "batch.kubernetes.io/job-tracking" in a separate
		// Pods.Update call after Phase 1 persisted the orphaned Pod metadata.
		if hadJobTracking {
			phase2Done := false
			for fAttempt := 0; fAttempt < 3; fAttempt++ {
				if fAttempt > 0 {
					refetched, gErr := kubeClient.CoreV1().Pods(ns).Get(ctx, podName, metav1.GetOptions{})
					if gErr != nil {
						if apierrors.IsNotFound(gErr) {
							return true, nil
						}
						return false, gErr
					}
					if string(refetched.UID) != string(targetUID) {
						return true, nil
					}
					if len(refetched.OwnerReferences) > 0 {
						break
					}
					livePod = refetched
				}
				if !workload.StripJobTrackingFinalizer(livePod) {
					phase2Done = true
					break
				}
				if _, uErr2 := kubeClient.CoreV1().Pods(ns).Update(ctx, livePod, metav1.UpdateOptions{}); uErr2 == nil || apierrors.IsNotFound(uErr2) {
					phase2Done = true
					break
				} else if !apierrors.IsConflict(uErr2) {
					return false, uErr2
				}
			}
			if !phase2Done {
				continue
			}
		}

		disownedOK = true
		if phase1Updated || hadJobTracking {
			didDisownMutate = true
			c.log.Info("Disowned preempted Pod via node-scoped controller proxy",
				"pod", podName, "namespace", ns, "node", verifiedNode, "deleteAfter", deleteAfter)
		}
		break
	}
	if !disownedOK {
		return false, fmt.Errorf("conflict disowning pod %s/%s after 3 attempts; refusing to delete still-owned pod", ns, podName)
	}
	if didDisownMutate && resolvedMigName != "" {
		dynClient := c.webhookDynamicClient()
		if isNilDynamicClient(dynClient) {
			c.persistAuthorizedGCOnHibernautWithClient(ctx, nil, ns, resolvedMigName, verifiedNode, restoreSnapID)
		} else if sm, gErr := dynClient.Resource(hibernautGVR).Namespace(ns).Get(ctx, resolvedMigName, metav1.GetOptions{}); gErr == nil && sm != nil {
			curPhase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
			curCurrent, _, _ := unstructured.NestedString(sm.Object, "status", "currentNode")
			curTarget, _, _ := unstructured.NestedString(sm.Object, "status", "targetNode")
			curActivePod, _, _ := unstructured.NestedString(sm.Object, "status", "activePod")
			curActivePodUID, _, _ := unstructured.NestedString(sm.Object, "status", "activePodUID")
			curPhase = strings.TrimSpace(curPhase)
			curCurrent = strings.TrimSpace(curCurrent)
			curTarget = strings.TrimSpace(curTarget)
			curActivePod = strings.TrimSpace(curActivePod)
			curActivePodUID = strings.TrimSpace(curActivePodUID)
			if curPhase != "Completed" && curPhase != "Failed" {
				if curCurrent == verifiedNode || curTarget == verifiedNode {
					c.persistAuthorizedGCOnHibernautWithClient(ctx, dynClient, ns, resolvedMigName, verifiedNode, restoreSnapID)
				} else if curCurrent == "" && curTarget == "" && restoreSnapID != "" {
					superseded := (curActivePodUID != "" && string(targetUID) != curActivePodUID) ||
						(curActivePod != "" && podName != curActivePod)
					if !superseded {
						c.persistAuthorizedGCOnHibernautWithClient(ctx, dynClient, ns, resolvedMigName, verifiedNode, restoreSnapID)
					}
				}
			}
		}
	}
	if deleteAfter && disownedOK && targetUID != "" {
		sleepDisownWatchFlush(ctx)
		grace := int64(0)
		delErr := kubeClient.CoreV1().Pods(ns).Delete(ctx, podName, metav1.DeleteOptions{
			GracePeriodSeconds: &grace,
			Preconditions:      &metav1.Preconditions{UID: &targetUID},
		})
		if delErr != nil && !apierrors.IsNotFound(delErr) {
			return false, delErr
		}
	}
	return false, nil
}

func (c *Controller) deleteFixedIdentityPodScoped(ctx context.Context, verifiedNode, ns, podName, expectedUID string) (bool, error) {
	ns = strings.TrimSpace(ns)
	podName = strings.TrimSpace(podName)
	expectedUID = strings.TrimSpace(expectedUID)
	if ns == "" || podName == "" {
		return false, fmt.Errorf("missing pod namespace or name")
	}
	if expectedUID == "" {
		return false, newAgentActionDenial(agentActionDenyInvalidReq, "forbidden: missing expectedPodUID")
	}
	if c.isProtectedNamespace(ns) {
		return false, newAgentActionDenial(agentActionDenyPolicy, "forbidden namespace %q", ns)
	}
	kubeClient := c.webhookKubeClient()
	if cached := c.getCachedPodReadOnly(ns, podName); cached != nil && isStampedGangPod(cached) {
		if gc := c.gangKubeClient(); gc != nil {
			kubeClient = gc
		}
	}
	if kubeClient == nil {
		return false, fmt.Errorf("kubernetes client unavailable")
	}
	livePod, err := kubeClient.CoreV1().Pods(ns).Get(ctx, podName, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return true, nil
		}
		return false, err
	}
	isGang := isStampedGangPod(livePod)
	if isGang {
		if gc := c.gangKubeClient(); gc != nil {
			kubeClient = gc
		}
	}
	if strings.TrimSpace(livePod.Spec.NodeName) != verifiedNode {
		return false, newAgentActionDenial(agentActionDenyNodeScope, "forbidden: pod %s/%s is scheduled on %q, not caller node %q", ns, podName, livePod.Spec.NodeName, verifiedNode)
	}
	if expectedUID != "" && string(livePod.UID) != expectedUID {
		return true, nil
	}
	if livePod.Status.Phase == corev1.PodSucceeded {
		return false, newAgentActionDenial(agentActionDenyPolicy, "forbidden: pod %s/%s has already succeeded", ns, podName)
	}
	if !isHibernautManagedPod(livePod) {
		return false, newAgentActionDenial(agentActionDenyPolicy, "forbidden: pod %s/%s is not managed by Hibernaut", ns, podName)
	}
	target, ok, _, _, _ := c.resolvePodTargetDetailed(ctx, livePod)
	if !ok || !target.FixedPodIdentity {
		return false, newAgentActionDenial(agentActionDenyPolicy, "forbidden: pod %s/%s is not a FixedPodIdentity workload", ns, podName)
	}
	restoreSnapID := podRestoreFromSnapshotID(livePod)
	wasAlreadyDeleting := livePod.DeletionTimestamp != nil
	persistedGC := false
	persistFixedIdentityGC := func() {
		if persistedGC || wasAlreadyDeleting || target.HibernautName == "" {
			return
		}
		persistedGC = true
		dynClient := c.webhookDynamicClient()
		if isGang {
			if gd := c.gangDynamicClient(); gd != nil {
				dynClient = gd
			}
		}
		if !c.isNodeFencedOnHibernaut(ctx, dynClient, ns, target.HibernautName, verifiedNode) {
			c.persistAuthorizedGCOnHibernaut(ctx, ns, target.HibernautName, verifiedNode, restoreSnapID)
		}
	}
	targetUID := livePod.UID
	if c.isNodeCurrentlyReady(ctx, verifiedNode) {
		// When the host node is still Ready, request a UID-preconditioned graceful
		// deletion (GracePeriodSeconds: 5) and return promptly once acknowledged.
		// The agent observes DeletionTimestamp and terminates its stopped container
		// locally so kubelet skips respawn and finishes RWO CSI unmount cleanly
		// without polling or force-deleting on a timer.
		graceFive := int64(5)
		delErr := kubeClient.CoreV1().Pods(ns).Delete(ctx, podName, metav1.DeleteOptions{
			GracePeriodSeconds: &graceFive,
			Preconditions:      &metav1.Preconditions{UID: &targetUID},
		})
		if delErr != nil && !apierrors.IsNotFound(delErr) {
			return false, delErr
		}
		if !apierrors.IsNotFound(delErr) {
			persistFixedIdentityGC()
		}
		c.log.Info("Requested graceful FixedPodIdentity Pod deletion post-commit via node-scoped controller proxy",
			"pod", podName, "namespace", ns, "node", verifiedNode, "workloadKind", target.WorkloadKind, "workloadName", target.WorkloadName)
		return false, nil
	}
	grace := int64(0)
	delErr := kubeClient.CoreV1().Pods(ns).Delete(ctx, podName, metav1.DeleteOptions{
		GracePeriodSeconds: &grace,
		Preconditions:      &metav1.Preconditions{UID: &targetUID},
	})
	if delErr != nil && !apierrors.IsNotFound(delErr) {
		return false, delErr
	}
	if !apierrors.IsNotFound(delErr) {
		persistFixedIdentityGC()
	}
	c.log.Info("Deleted FixedPodIdentity Pod post-commit without disownment via node-scoped controller proxy",
		"pod", podName, "namespace", ns, "node", verifiedNode, "workloadKind", target.WorkloadKind, "workloadName", target.WorkloadName)
	return false, nil
}

// isAuthorizedPendingRestoreDoneSnapshotOnSM authorizes wantSnap for ActionMarkPodRestoreDone
// strictly against the live CR's active/target/committed snapshot precedence:
// activeRestoreSnapshotID -> restoreTargetSnapshotID (if set) -> lastSnapshotID,
// rejecting exhaustedSnapshotID and incompatibleSnapshotIDs.
func isAuthorizedPendingRestoreDoneSnapshotOnSM(sm *unstructured.Unstructured, snapID string) bool {
	snapID = strings.TrimSpace(snapID)
	if sm == nil || snapID == "" || !gcsstore.IsValidSnapshotID(snapID) {
		return false
	}
	if exhausted, _, _ := unstructured.NestedString(sm.Object, "status", "exhaustedSnapshotID"); strings.TrimSpace(exhausted) == snapID {
		return false
	}
	if incompat, _, _ := unstructured.NestedStringSlice(sm.Object, "status", "incompatibleSnapshotIDs"); slices.Contains(incompat, snapID) {
		return false
	}
	if active, _, _ := unstructured.NestedString(sm.Object, "status", "activeRestoreSnapshotID"); strings.TrimSpace(active) != "" {
		return strings.TrimSpace(active) == snapID
	}
	if target, _, _ := unstructured.NestedString(sm.Object, "status", "restoreTargetSnapshotID"); strings.TrimSpace(target) != "" {
		return strings.TrimSpace(target) == snapID
	}
	lastSnap, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotID")
	return strings.TrimSpace(lastSnap) == snapID
}

func isAuthorizedRestoreSnapshotOnSM(sm *unstructured.Unstructured, snapID string) bool {
	snapID = strings.TrimSpace(snapID)
	if sm == nil || snapID == "" || !gcsstore.IsValidSnapshotID(snapID) {
		return false
	}
	for _, field := range []string{
		"lastSnapshotID",
		"previousSnapshotID",
		"restoreTargetSnapshotID",
		"inProgressSnapshotID",
	} {
		if v, _, _ := unstructured.NestedString(sm.Object, "status", field); strings.TrimSpace(v) == snapID {
			return true
		}
	}
	return false
}

func (c *Controller) isNodeFencedOnHibernaut(ctx context.Context, dynClient dynamic.Interface, ns, smName, verifiedNode string) bool {
	ns = strings.TrimSpace(ns)
	smName = strings.TrimSpace(smName)
	verifiedNode = strings.TrimSpace(verifiedNode)
	if c == nil || isNilDynamicClient(dynClient) || ns == "" || smName == "" || verifiedNode == "" {
		return false
	}
	sm, err := dynClient.Resource(hibernautGVR).Namespace(ns).Get(ctx, smName, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return false
		}
		return true
	}
	if sm == nil {
		return false
	}
	curPhase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
	curCurrent, _, _ := unstructured.NestedString(sm.Object, "status", "currentNode")
	curTarget, _, _ := unstructured.NestedString(sm.Object, "status", "targetNode")
	curPhase = strings.TrimSpace(curPhase)
	curCurrent = strings.TrimSpace(curCurrent)
	curTarget = strings.TrimSpace(curTarget)
	if curPhase == "Completed" || curPhase == "Failed" {
		return true
	}
	return (curCurrent != "" && curCurrent != verifiedNode) || (curTarget != "" && curTarget != verifiedNode)
}

func inferPodAnnotationAction(setAnns map[string]string, delKeys []string) string {
	if setAnns["hibernaut.gke.io/cold-restarted"] == "true" {
		return internalauth.ActionMarkPodColdRestarted
	}
	if setAnns["hibernaut.gke.io/restored"] == "true" {
		return internalauth.ActionMarkPodRestoreDone
	}
	if slices.Contains(delKeys, "hibernaut.gke.io/restored") {
		return internalauth.ActionClearPodRestoreDone
	}
	return ""
}

func targetContainerHasExited(pod *corev1.Pod) bool {
	if pod == nil {
		return false
	}
	targetName := workload.RestoredTargetContainerName(pod)
	var targetCS *corev1.ContainerStatus
	for i := range pod.Status.ContainerStatuses {
		cs := &pod.Status.ContainerStatuses[i]
		if targetName != "" && cs.Name != targetName {
			continue
		}
		targetCS = cs
		break
	}
	if targetCS == nil {
		return false
	}
	var restoredRC int32 = -1
	var restoredCID, restoredLastTermCID string
	hasIdentity := false
	if pod.Annotations != nil {
		if rc, cid, lastCID, ok := workload.ParseRestoredContainerIdentity(pod.Annotations[workload.AnnotationRestoredContainer]); ok {
			restoredRC = rc
			restoredCID = cid
			restoredLastTermCID = lastCID
			hasIdentity = true
		}
	}
	if targetCS.State.Terminated != nil {
		if targetCS.State.Terminated.ExitCode == 0 {
			return false
		}
		if hasIdentity {
			if termCID := workload.StripContainerIDScheme(targetCS.State.Terminated.ContainerID); termCID != "" {
				if restoredCID != "" && termCID == restoredCID {
					return true
				}
				if restoredLastTermCID != "" && termCID == restoredLastTermCID {
					return false
				}
				if restoredCID != "" && termCID != restoredCID && restoredRC >= 0 && targetCS.RestartCount <= restoredRC {
					return false
				}
			}
		}
		return true
	}
	if targetCS.RestartCount > 0 {
		if !hasIdentity {
			return true
		}
		curCID := workload.StripContainerIDScheme(targetCS.ContainerID)
		var lastTermCID string
		if targetCS.LastTerminationState.Terminated != nil {
			lastTermCID = workload.StripContainerIDScheme(targetCS.LastTerminationState.Terminated.ContainerID)
		}
		switch {
		case restoredCID != "" && lastTermCID != "" && lastTermCID == restoredCID:
			return true
		case restoredCID != "" && curCID != "" && curCID == restoredCID:
			return false
		case restoredCID != "" && curCID != "" && curCID != restoredCID:
			return restoredLastTermCID == "" || curCID != restoredLastTermCID
		case restoredRC >= 0 && targetCS.RestartCount > restoredRC:
			return true
		case restoredLastTermCID != "" && lastTermCID != "" && lastTermCID == restoredLastTermCID && (restoredRC < 0 || targetCS.RestartCount <= restoredRC):
			return false
		case restoredRC >= 0 && targetCS.RestartCount <= restoredRC:
			return false
		default:
			return true
		}
	}
	return false
}

func (c *Controller) patchPodAnnotationsScoped(ctx context.Context, verifiedNode, ns, podName, expectedUID string, setAnns map[string]string, delKeys []string) (bool, error) {
	return c.patchPodAnnotationsScopedWithRestoredCID(ctx, verifiedNode, inferPodAnnotationAction(setAnns, delKeys), ns, podName, expectedUID, setAnns, delKeys, "")
}

func (c *Controller) patchPodAnnotationsScopedWithRestoredCID(ctx context.Context, verifiedNode, action, ns, podName, expectedUID string, setAnns map[string]string, delKeys []string, restoredCID string) (bool, error) {
	ns = strings.TrimSpace(ns)
	podName = strings.TrimSpace(podName)
	expectedUID = strings.TrimSpace(expectedUID)
	action = strings.TrimSpace(action)
	if ns == "" || podName == "" {
		return false, fmt.Errorf("missing pod namespace or name")
	}
	if expectedUID == "" {
		return false, newAgentActionDenial(agentActionDenyInvalidReq, "forbidden: missing expectedPodUID")
	}
	if c.isProtectedNamespace(ns) {
		return false, newAgentActionDenial(agentActionDenyPolicy, "forbidden namespace %q", ns)
	}
	kubeClient := c.webhookKubeClient()
	if kubeClient == nil {
		return false, fmt.Errorf("kubernetes client unavailable")
	}
	dynClient := c.webhookDynamicClient()
	for attempt := 0; attempt < 3; attempt++ {
		livePod, err := kubeClient.CoreV1().Pods(ns).Get(ctx, podName, metav1.GetOptions{})
		if err != nil {
			if apierrors.IsNotFound(err) {
				return true, nil
			}
			return false, err
		}
		if strings.TrimSpace(livePod.Spec.NodeName) != verifiedNode {
			return false, newAgentActionDenial(agentActionDenyNodeScope, "forbidden: pod %s/%s is scheduled on %q, not caller node %q", ns, podName, livePod.Spec.NodeName, verifiedNode)
		}
		if expectedUID != "" && string(livePod.UID) != expectedUID {
			return true, nil
		}
		if !isHibernautManagedPod(livePod) {
			return false, newAgentActionDenial(agentActionDenyPolicy, "forbidden: pod %s/%s is not managed by Hibernaut", ns, podName)
		}
		if isPodDisowned(livePod) || livePod.DeletionTimestamp != nil {
			return false, newAgentActionDenial(agentActionDenyPolicy, "forbidden: pod %s/%s is disowned or terminating", ns, podName)
		}
		if livePod.Status.Phase == corev1.PodSucceeded || livePod.Status.Phase == corev1.PodFailed {
			return false, newAgentActionDenial(agentActionDenyPolicy, "forbidden: pod %s/%s is already terminated (%s)", ns, podName, livePod.Status.Phase)
		}
		var target workload.Target
		var hasTarget bool
		var migName string
		if t, ok, _, _, _ := c.resolvePodTargetDetailed(ctx, livePod); ok {
			target = t
			hasTarget = true
			migName = t.HibernautName
		}
		if migName == "" {
			migName = cmp.Or(
				strings.TrimSpace(livePod.Annotations[workload.AnnotationMigrationName]),
				strings.TrimSpace(livePod.Labels[workload.LabelMigration]),
				strings.TrimSpace(workload.ParentBatchJobName(livePod)),
			)
		}
		var sm *unstructured.Unstructured
		var smErr error
		var curCurrent, curTarget, curPhase, curActivePod, curActivePodUID string
		if migName != "" && !isNilDynamicClient(dynClient) {
			sm, smErr = dynClient.Resource(hibernautGVR).Namespace(ns).Get(ctx, migName, metav1.GetOptions{})
			if smErr != nil && !apierrors.IsNotFound(smErr) {
				return false, fmt.Errorf("get Hibernaut %s/%s: %w", ns, migName, smErr)
			}
			if smErr == nil && sm != nil {
				curCurrent, _, _ = unstructured.NestedString(sm.Object, "status", "currentNode")
				curTarget, _, _ = unstructured.NestedString(sm.Object, "status", "targetNode")
				curPhase, _, _ = unstructured.NestedString(sm.Object, "status", "phase")
				curActivePod, _, _ = unstructured.NestedString(sm.Object, "status", "activePod")
				curActivePodUID, _, _ = unstructured.NestedString(sm.Object, "status", "activePodUID")
				curCurrent = strings.TrimSpace(curCurrent)
				curTarget = strings.TrimSpace(curTarget)
				curPhase = strings.TrimSpace(curPhase)
				curActivePod = strings.TrimSpace(curActivePod)
				curActivePodUID = strings.TrimSpace(curActivePodUID)
			}
		}
		smTerminal := smErr == nil && sm != nil && (curPhase == "Completed" || curPhase == "Failed")
		if smTerminal {
			return false, newAgentActionDenial(agentActionDenyPolicy, "forbidden: Hibernaut %s/%s is in terminal phase %q", ns, migName, curPhase)
		}
		wasRestored := livePod.Annotations["hibernaut.gke.io/restored"] == "true"
		activePodMismatch := smErr == nil && sm != nil &&
			((curActivePodUID != "" && string(livePod.UID) != curActivePodUID) ||
				(curActivePod != "" && livePod.Name != curActivePod))
		if action == internalauth.ActionMarkPodColdRestarted && smErr == nil && sm != nil &&
			(curPhase == "Running" || curPhase == "Running (ColdRestart)" || curPhase == "Resumed") && activePodMismatch {
			return false, newAgentActionDenial(agentActionDenyFenced, "forbidden: pod %s/%s on node %q cannot mark cold-restarted while Hibernaut %s/%s is %q for activePod %q",
				ns, podName, verifiedNode, ns, migName, curPhase, curActivePod)
		}
		// During holderless migration phases (Migrating, Migrating (ColdRestart), Suspended),
		// status.activePod can still reference the old preempted Pod before an unrestored
		// replacement Pod triggers agent-side in-place ColdRestart (for example on agent-detected
		// maxSnapshotAge expiry). Permit ActionMarkPodColdRestarted when the CR is not held by
		// another node and this Pod has not yet been restored.
		coldRestartInHolderlessMigration := action == internalauth.ActionMarkPodColdRestarted &&
			!wasRestored &&
			(curPhase == "Migrating" || curPhase == "Migrating (ColdRestart)" || curPhase == "Suspended") &&
			curCurrent == "" && (curTarget == "" || curTarget == verifiedNode)
		fencedByOtherHolder := smErr == nil && sm != nil && ((activePodMismatch && !coldRestartInHolderlessMigration) ||
			(curCurrent != "" && curCurrent != verifiedNode) ||
			(curTarget != "" && curTarget != verifiedNode))
		if fencedByOtherHolder {
			return false, newAgentActionDenial(agentActionDenyFenced, "forbidden: pod %s/%s on node %q is fenced by Hibernaut %s/%s (phase=%q currentNode=%q targetNode=%q activePod=%q)",
				ns, podName, verifiedNode, ns, migName, curPhase, curCurrent, curTarget, curActivePod)
		}

		liveRawRestoreFrom := strings.TrimSpace(livePod.Annotations[annRestoreFrom])
		liveIsPending := strings.HasPrefix(liveRawRestoreFrom, pendingRestorePrefix)
		liveSnap := podRestoreFromSnapshotID(livePod)
		wantSnap := strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(setAnns[annRestoreFrom]), pendingRestorePrefix))
		isControllerless := hasTarget && target.WorkloadKind == workload.KindPod && metav1.GetControllerOfNoCopy(livePod) == nil
		canControllerlessResetExited := isControllerless &&
			livePod.Spec.RestartPolicy != corev1.RestartPolicyNever &&
			livePod.Annotations[annEntrypointContainer] != "true" &&
			targetContainerHasExited(livePod)

		switch action {
		case internalauth.ActionMarkPodRestoreDone:
			if liveSnap == "" {
				return false, newAgentActionDenial(agentActionDenySnapshotScope, "forbidden: pod %s/%s has no valid restore-from snapshot annotation", ns, podName)
			}
			if livePod.Annotations["hibernaut.gke.io/cold-restarted"] == "true" {
				return false, newAgentActionDenial(agentActionDenyPolicy, "forbidden: pod %s/%s is already cold-restarted", ns, podName)
			}
			if liveIsPending && wantSnap == "" {
				return false, newAgentActionDenial(agentActionDenySnapshotScope, "forbidden: pending restore pod %s/%s requires explicit resolved snapshotID to mark restore done", ns, podName)
			}
			if wantSnap != "" {
				if !gcsstore.IsValidSnapshotID(wantSnap) {
					return false, fmt.Errorf("invalid snapshotID %q", wantSnap)
				}
				// Pods carrying a pending:<id> restore-from annotation MUST authorize wantSnap
				// strictly against the live Hibernaut CR (activeRestoreSnapshotID, else
				// restoreTargetSnapshotID, else lastSnapshotID; rejecting exhausted/incompatible
				// IDs) rather than matching the pending annotation or abandoned/inProgress IDs.
				matchesLivePod := !liveIsPending && liveSnap != "" && wantSnap == liveSnap
				matchesSM := smErr == nil && sm != nil && !wasRestored && !activePodMismatch &&
					(curCurrent == verifiedNode || curTarget == verifiedNode) &&
					isAuthorizedPendingRestoreDoneSnapshotOnSM(sm, wantSnap)
				if !matchesLivePod && !matchesSM {
					return false, newAgentActionDenial(agentActionDenySnapshotScope, "forbidden: snapshotID %q is not authorized for pod %s/%s on node %q", wantSnap, ns, podName, verifiedNode)
				}
			}
		case internalauth.ActionClearPodRestoreDone:
			if !wasRestored {
				return false, newAgentActionDenial(agentActionDenyPolicy, "forbidden: pod %s/%s is not marked restored", ns, podName)
			}
			if !isControllerless {
				return false, newAgentActionDenial(agentActionDenyPolicy, "forbidden: clear-pod-restore-done requires a controllerless KindPod (%s/%s)", ns, podName)
			}
			if livePod.Spec.RestartPolicy == corev1.RestartPolicyNever {
				return false, newAgentActionDenial(agentActionDenyPolicy, "forbidden: clear-pod-restore-done is not allowed for RestartPolicy=Never pod %s/%s", ns, podName)
			}
			if livePod.Annotations[annEntrypointContainer] == "true" {
				return false, newAgentActionDenial(agentActionDenyPolicy, "forbidden: clear-pod-restore-done is not allowed for ENTRYPOINT-only pod %s/%s", ns, podName)
			}
			smMigrating := smErr == nil && sm != nil && (curPhase == "Migrating" || curPhase == "Migrating (ColdRestart)")
			if !smMigrating && !targetContainerHasExited(livePod) {
				return false, newAgentActionDenial(agentActionDenyPolicy, "forbidden: pod %s/%s target container has not exited and Hibernaut %s/%s is not migrating (phase=%q)", ns, podName, ns, migName, curPhase)
			}
		case internalauth.ActionMarkPodColdRestarted:
			if liveSnap == "" {
				return false, newAgentActionDenial(agentActionDenySnapshotScope, "forbidden: pod %s/%s has no valid restore-from snapshot annotation", ns, podName)
			}
			if wasRestored && !canControllerlessResetExited {
				return false, newAgentActionDenial(agentActionDenyPolicy, "forbidden: pod %s/%s is already restored", ns, podName)
			}
		default:
			return false, newAgentActionDenial(agentActionDenyInvalidReq, "forbidden: unsupported pod annotation action %q", action)
		}

		if livePod.Annotations == nil {
			livePod.Annotations = make(map[string]string)
		}
		changed := false
		for _, k := range delKeys {
			if _, exists := livePod.Annotations[k]; exists {
				delete(livePod.Annotations, k)
				changed = true
			}
		}
		for k, v := range setAnns {
			if k == workload.AnnotationRestoredAt && wasRestored && strings.TrimSpace(livePod.Annotations[workload.AnnotationRestoredAt]) != "" {
				continue
			}
			if livePod.Annotations[k] != v {
				livePod.Annotations[k] = v
				changed = true
			}
		}
		if setAnns["hibernaut.gke.io/restored"] == "true" &&
			(!wasRestored || strings.TrimSpace(livePod.Annotations[workload.AnnotationRestoredContainer]) == "") {
			if idVal := workload.FormatRestoredContainerIdentity(livePod, restoredCID); idVal != "" && livePod.Annotations[workload.AnnotationRestoredContainer] != idVal {
				livePod.Annotations[workload.AnnotationRestoredContainer] = idVal
				changed = true
			}
		}
		if !changed {
			return false, nil
		}
		if _, uErr := kubeClient.CoreV1().Pods(ns).Update(ctx, livePod, metav1.UpdateOptions{}); uErr == nil {
			nodeHoldsSM := smErr == nil && sm != nil && (curCurrent == verifiedNode || curTarget == verifiedNode)
			if migName != "" && action != internalauth.ActionClearPodRestoreDone && nodeHoldsSM {
				c.persistAuthorizedGCOnHibernaut(ctx, ns, migName, verifiedNode, liveSnap, wantSnap)
			}
			return false, nil
		} else if !apierrors.IsConflict(uErr) {
			return false, uErr
		}
	}
	return false, fmt.Errorf("conflict patching pod %s/%s annotations", ns, podName)
}

func (c *Controller) nodeOwnsLivePodForMigration(ctx context.Context, verifiedNode, ns, smName, curActivePod, curActivePodUID string) bool {
	if c == nil || verifiedNode == "" || ns == "" || smName == "" {
		return false
	}
	curActivePod = strings.TrimSpace(curActivePod)
	curActivePodUID = strings.TrimSpace(curActivePodUID)
	pods, err := c.listPodsForMigrationReadOnly(ctx, ns, smName)
	if err != nil {
		return false
	}
	var livePods []*corev1.Pod
	for _, p := range pods {
		if p == nil ||
			p.DeletionTimestamp != nil ||
			isPodDisowned(p) ||
			p.Status.Phase == corev1.PodSucceeded ||
			p.Status.Phase == corev1.PodFailed {
			continue
		}
		if !podMatchesMigration(p, smName) {
			continue
		}
		livePods = append(livePods, p)
	}
	if curActivePod != "" || curActivePodUID != "" {
		for _, p := range livePods {
			if strings.TrimSpace(p.Spec.NodeName) != verifiedNode {
				continue
			}
			if curActivePodUID != "" && string(p.UID) != curActivePodUID {
				continue
			}
			if curActivePod != "" && p.Name != curActivePod {
				continue
			}
			return true
		}
		return false
	}
	var newestOnNode *corev1.Pod
	for _, p := range livePods {
		if strings.TrimSpace(p.Spec.NodeName) != verifiedNode {
			continue
		}
		if newestOnNode == nil || p.CreationTimestamp.After(newestOnNode.CreationTimestamp.Time) {
			newestOnNode = p
		}
	}
	if newestOnNode == nil {
		return false
	}
	for _, p := range livePods {
		if p.UID == newestOnNode.UID {
			continue
		}
		if p.CreationTimestamp.After(newestOnNode.CreationTimestamp.Time) {
			return false
		}
	}
	return true
}

func (c *Controller) clearHibernautTriggerAnnotationsScoped(ctx context.Context, verifiedNode, ns, smName string, keys []string) error {
	ns = strings.TrimSpace(ns)
	smName = strings.TrimSpace(smName)
	if ns == "" || smName == "" {
		return nil
	}
	if c.isProtectedNamespace(ns) {
		return newAgentActionDenial(agentActionDenyPolicy, "forbidden namespace %q", ns)
	}
	dynClient := c.webhookDynamicClient()
	if len(keys) == 0 || dynClient == nil {
		return nil
	}
	allowedKeys := map[string]bool{
		"hibernaut.gke.io/trigger-preemption":       true,
		"hibernaut.gke.io/simulate-compat-mismatch": true,
	}
	for _, k := range keys {
		if !allowedKeys[k] {
			return newAgentActionDenial(agentActionDenyPolicy, "forbidden annotation key %q", k)
		}
	}
	for attempt := 0; attempt < 3; attempt++ {
		sm, err := dynClient.Resource(hibernautGVR).Namespace(ns).Get(ctx, smName, metav1.GetOptions{})
		if err != nil {
			if apierrors.IsNotFound(err) {
				return nil
			}
			return err
		}
		curPhase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
		curPhase = strings.TrimSpace(curPhase)
		if curPhase == "Completed" || curPhase == "Failed" {
			return newAgentActionDenial(agentActionDenyPolicy, "forbidden: Hibernaut %s/%s is in terminal phase %q", ns, smName, curPhase)
		}
		curNode, _, _ := unstructured.NestedString(sm.Object, "status", "currentNode")
		targetNode, _, _ := unstructured.NestedString(sm.Object, "status", "targetNode")
		curActivePod, _, _ := unstructured.NestedString(sm.Object, "status", "activePod")
		curActivePodUID, _, _ := unstructured.NestedString(sm.Object, "status", "activePodUID")
		curNode = strings.TrimSpace(curNode)
		targetNode = strings.TrimSpace(targetNode)
		nodeAuthorized := (curNode != "" && verifiedNode == curNode) ||
			(targetNode != "" && verifiedNode == targetNode) ||
			(curNode == "" && targetNode == "" && c.nodeOwnsLivePodForMigration(ctx, verifiedNode, ns, smName, curActivePod, curActivePodUID))
		if !nodeAuthorized {
			return newAgentActionDenial(agentActionDenyNodeScope, "forbidden: Hibernaut %s/%s belongs to node %q (targetNode %q), not %q", ns, smName, curNode, targetNode, verifiedNode)
		}
		anns := sm.GetAnnotations()
		if len(anns) == 0 {
			return nil
		}
		changed := false
		for _, k := range keys {
			if _, exists := anns[k]; exists {
				delete(anns, k)
				changed = true
			}
		}
		if !changed {
			return nil
		}
		sm.SetAnnotations(anns)
		if _, uErr := dynClient.Resource(hibernautGVR).Namespace(ns).Update(ctx, sm, metav1.UpdateOptions{}); uErr == nil {
			return nil
		} else if !apierrors.IsConflict(uErr) {
			return uErr
		}
	}
	return nil
}

func rejectCustomerHibernautHostPath(pod *corev1.Pod) (bool, string) {
	if pod == nil {
		return false, ""
	}
	for _, v := range pod.Spec.Volumes {
		if v.Name == "hibernaut-bin" {
			return true, "volume name hibernaut-bin is reserved and hostPath binary mounts are prohibited"
		}
		if v.HostPath != nil {
			raw := strings.TrimSpace(v.HostPath.Path)
			if raw != "" {
				hp := filepath.Clean(raw)
				if hp == "/" || hp == "/var" || hp == "/var/lib" || hp == "/var/lib/hibernaut" || strings.HasPrefix(hp, "/var/lib/hibernaut/") {
					return true, fmt.Sprintf("mounting prohibited hostPath %q in workload pods is prohibited", raw)
				}
			}
		}
	}
	return false, ""
}

func podHasMultiNodeEnv(pod *corev1.Pod) (bool, string) {
	if pod == nil {
		return false, ""
	}
	multiNodeKeys := []string{
		"SLURM_NNODES",
		"SLURM_JOB_NUM_NODES",
		"NNODES",
		"PET_NNODES",
		"GROUP_WORLD_SIZE",
		"LWS_GROUP_SIZE",
	}
	podGPUs := max(1, int(workload.PodGPUCount(pod)))
	checkContainer := func(c corev1.Container) (bool, string) {
		worldSize := 0
		localWorldSize := 0
		for _, e := range c.Env {
			val := strings.TrimSpace(e.Value)
			if slices.Contains(multiNodeKeys, e.Name) {
				if n, err := strconv.Atoi(val); err == nil && n > 1 {
					return true, fmt.Sprintf("container %s specifies multi-node %s=%d", c.Name, e.Name, n)
				}
			}
			switch e.Name {
			case "WORLD_SIZE":
				if n, err := strconv.Atoi(val); err == nil && n > 0 {
					worldSize = n
				}
			case "LOCAL_WORLD_SIZE", "NPROC_PER_NODE", "PET_NPROC_PER_NODE":
				if n, err := strconv.Atoi(val); err == nil && n > 0 {
					localWorldSize = n
				}
			}
		}
		if worldSize > 1 {
			limit := podGPUs
			if localWorldSize > 0 {
				limit = localWorldSize
			}
			if worldSize > limit {
				return true, fmt.Sprintf("container %s specifies multi-node WORLD_SIZE=%d (> single-pod rank count %d)", c.Name, worldSize, limit)
			}
		}
		return false, ""
	}
	for _, c := range pod.Spec.Containers {
		if multi, reason := checkContainer(c); multi {
			return true, reason
		}
	}
	for _, ic := range pod.Spec.InitContainers {
		if ic.RestartPolicy != nil && *ic.RestartPolicy == corev1.ContainerRestartPolicyAlways {
			if multi, reason := checkContainer(ic); multi {
				return true, reason
			}
		}
	}
	return false, ""
}

func isMultiPodJobSetWithPodOptIn(js *unstructured.Unstructured, podRJName string, podIndepOptIn bool) (bool, string) {
	if js == nil {
		return false, ""
	}
	topIndep := js.GetAnnotations()[annIndependentTasks] == "true"
	topEnabled := js.GetLabels()[labelEnabled] == "true"
	trimPodRJ := strings.TrimSpace(podRJName)
	anyEnabled := topEnabled || trimPodRJ != ""
	repJobs, _, _ := unstructured.NestedSlice(js.Object, "spec", "replicatedJobs")

	type parsedRJ struct {
		name            string
		enabled         bool
		indep           bool
		replicas        int64
		parallelism     int64
		completions     int64
		compMode        string
		completeDeps    map[string]bool
		nonCompleteDeps map[string]bool
		allDeps         map[string]bool
	}
	parsed := make([]parsedRJ, 0, len(repJobs))
	nameCount := make(map[string]int, len(repJobs))
	byName := make(map[string]int, len(repJobs))
	enabledActive := make([]int, 0, len(repJobs))
	enabledNames := make(map[string]bool, len(repJobs))
	for _, rawRJ := range repJobs {
		rj, ok := rawRJ.(map[string]interface{})
		if !ok {
			continue
		}
		repName, _ := rj["name"].(string)
		repName = strings.TrimSpace(repName)
		if repName != "" {
			nameCount[repName]++
			byName[repName] = len(parsed)
		}
		podLabels, _, _ := unstructured.NestedStringMap(rj, "template", "spec", "template", "metadata", "labels")
		rjEnabled := topEnabled || podLabels[labelEnabled] == "true" || (trimPodRJ != "" && repName == trimPodRJ)
		if rjEnabled {
			anyEnabled = true
			if repName != "" {
				enabledNames[repName] = true
			}
		}
		rjAnns, _, _ := unstructured.NestedStringMap(rj, "template", "metadata", "annotations")
		podAnns, _, _ := unstructured.NestedStringMap(rj, "template", "spec", "template", "metadata", "annotations")
		rjIndep := topIndep ||
			rjAnns[annIndependentTasks] == "true" ||
			podAnns[annIndependentTasks] == "true" ||
			(podIndepOptIn && repName != "" && repName == trimPodRJ)

		replicas, hasRep, _ := unstructured.NestedInt64(rj, "replicas")
		if !hasRep || replicas < 0 {
			replicas = 1
		}
		parallelism, hasPar, _ := unstructured.NestedInt64(rj, "template", "spec", "parallelism")
		if !hasPar || parallelism <= 0 {
			parallelism = 1
		}
		completions, hasComp, _ := unstructured.NestedInt64(rj, "template", "spec", "completions")
		if !hasComp || completions <= 0 {
			completions = parallelism
		}
		compMode, _, _ := unstructured.NestedString(rj, "template", "spec", "completionMode")
		compMode = strings.TrimSpace(compMode)

		rawDeps, _, _ := unstructured.NestedSlice(rj, "dependsOn")
		var completeDeps, nonCompleteDeps, allDeps map[string]bool
		for _, rawDep := range rawDeps {
			dep, ok := rawDep.(map[string]interface{})
			if !ok {
				continue
			}
			depName, _ := dep["name"].(string)
			depName = strings.TrimSpace(depName)
			if depName == "" {
				continue
			}
			if allDeps == nil {
				allDeps = make(map[string]bool)
			}
			allDeps[depName] = true
			depStatus, _ := dep["status"].(string)
			if strings.TrimSpace(depStatus) == "Complete" {
				if completeDeps == nil {
					completeDeps = make(map[string]bool)
				}
				completeDeps[depName] = true
			} else {
				if nonCompleteDeps == nil {
					nonCompleteDeps = make(map[string]bool)
				}
				nonCompleteDeps[depName] = true
			}
		}
		for depName := range nonCompleteDeps {
			delete(completeDeps, depName)
		}

		idx := len(parsed)
		parsed = append(parsed, parsedRJ{
			name:            repName,
			enabled:         rjEnabled,
			indep:           rjIndep,
			replicas:        replicas,
			parallelism:     parallelism,
			completions:     completions,
			compMode:        compMode,
			completeDeps:    completeDeps,
			nonCompleteDeps: nonCompleteDeps,
			allDeps:         allDeps,
		})
		if rjEnabled && replicas > 0 {
			enabledActive = append(enabledActive, idx)
		}
	}

	// hasCycleOrReachesEnabled reports whether node startIdx participates in or can reach
	// a cycle, a duplicate replicatedJob name, or any opted-in replicatedJob via allDeps.
	hasCycleOrReachesEnabled := func(startIdx int) bool {
		state := make([]uint8, len(parsed)) // 0=unvisited, 1=visiting, 2=safe
		var dfs func(int) bool
		dfs = func(u int) bool {
			state[u] = 1
			for depName := range parsed[u].allDeps {
				if enabledNames[depName] || nameCount[depName] > 1 {
					return true
				}
				v, exists := byName[depName]
				if !exists {
					continue
				}
				if parsed[v].enabled || state[v] == 1 {
					return true
				}
				if state[v] == 0 && dfs(v) {
					return true
				}
			}
			state[u] = 2
			return false
		}
		return dfs(startIdx)
	}

	// reachesViaComplete reports whether enabledIdx reaches targetIdx strictly through
	// status:"Complete" edges across uniquely named, acyclic, non-opted-in intermediates.
	reachesViaComplete := func(enabledIdx, targetIdx int) bool {
		visited := make([]bool, len(parsed))
		queue := make([]string, 0, len(parsed[enabledIdx].completeDeps))
		for depName := range parsed[enabledIdx].completeDeps {
			queue = append(queue, depName)
		}
		for len(queue) > 0 {
			curName := queue[0]
			queue = queue[1:]
			if curName == "" || nameCount[curName] != 1 {
				continue
			}
			curIdx, exists := byName[curName]
			if !exists || visited[curIdx] {
				continue
			}
			visited[curIdx] = true
			if parsed[curIdx].enabled || hasCycleOrReachesEnabled(curIdx) {
				continue
			}
			if curIdx == targetIdx {
				return true
			}
			for nextDep := range parsed[curIdx].completeDeps {
				queue = append(queue, nextDep)
			}
		}
		return false
	}

	isSequentialNonOptedInInit := func(targetIdx int) bool {
		entry := parsed[targetIdx]
		if entry.enabled || entry.name == "" || nameCount[entry.name] != 1 || len(enabledActive) == 0 {
			return false
		}
		if hasCycleOrReachesEnabled(targetIdx) {
			return false
		}
		for _, idx := range enabledActive {
			if !reachesViaComplete(idx, targetIdx) {
				return false
			}
		}
		return true
	}

	totalPods := int64(0)
	hasNonIndepRJ := false
	var multiReason string
	for i, entry := range parsed {
		if entry.indep {
			if entry.replicas > 0 && (entry.parallelism > 1 || entry.completions > 1) {
				if !strings.EqualFold(entry.compMode, string(batchv1.IndexedCompletion)) {
					shownMode := cmp.Or(entry.compMode, string(batchv1.NonIndexedCompletion))
					if multiReason == "" {
						multiReason = fmt.Sprintf("NonIndexed independent-tasks JobSet %s replicatedJob %q sets %s=true with parallelism=%d completions=%d and completionMode=%s; %s=true on multi-pod JobSet replicatedJobs requires template.spec.completionMode: Indexed",
							js.GetName(), entry.name, annIndependentTasks, entry.parallelism, entry.completions, shownMode, annIndependentTasks)
					}
					anyEnabled = true
				}
			}
			totalPods += entry.replicas * entry.parallelism
			continue
		}
		if isSequentialNonOptedInInit(i) {
			continue
		}
		if entry.replicas > 0 {
			hasNonIndepRJ = true
		}
		if (entry.replicas > 1 || entry.parallelism > 1) && multiReason == "" && entry.replicas > 0 {
			multiReason = fmt.Sprintf("JobSet %s replicatedJob %q has replicas=%d parallelism=%d (>1 pod); Hibernaut supports single-node workloads only", js.GetName(), entry.name, entry.replicas, entry.parallelism)
		}
		totalPods += entry.replicas * entry.parallelism
	}
	if !anyEnabled {
		return false, ""
	}
	if multiReason != "" {
		return true, multiReason
	}
	if hasNonIndepRJ && totalPods > 1 {
		return true, fmt.Sprintf("JobSet %s spans %d coordinated pods across replicatedJobs; Hibernaut supports single-node workloads only", js.GetName(), totalPods)
	}
	return false, ""
}

func isMultiPodJobSet(js *unstructured.Unstructured) (bool, string) {
	return isMultiPodJobSetWithPodOptIn(js, "", false)
}

func isMultiPodPyTorchJobWithPodOptIn(ptj *unstructured.Unstructured, podReplicaType string, podIndepOptIn bool) (bool, string) {
	if ptj == nil {
		return false, ""
	}
	topIndep := ptj.GetAnnotations()[annIndependentTasks] == "true"
	anyEnabled := ptj.GetLabels()[labelEnabled] == "true"
	repSpecs, _, _ := unstructured.NestedMap(ptj.Object, "spec", "pytorchReplicaSpecs")
	rTypes := make([]string, 0, len(repSpecs))
	for rType := range repSpecs {
		rTypes = append(rTypes, rType)
	}
	slices.Sort(rTypes)

	hasMaster := false
	for _, rType := range rTypes {
		if strings.EqualFold(strings.TrimSpace(rType), "master") {
			if specMap, ok := repSpecs[rType].(map[string]interface{}); ok {
				if reps, hasRep, _ := unstructured.NestedInt64(specMap, "replicas"); !hasRep || reps > 0 {
					hasMaster = true
				}
			}
		}
	}

	totalReplicas := int64(0)
	hasNonIndepSpec := false
	var multiReason string
	for _, rType := range rTypes {
		specMap, ok := repSpecs[rType].(map[string]interface{})
		if !ok {
			continue
		}
		podLabels, _, _ := unstructured.NestedStringMap(specMap, "template", "metadata", "labels")
		if podLabels[labelEnabled] == "true" {
			anyEnabled = true
		}
		podAnns, _, _ := unstructured.NestedStringMap(specMap, "template", "metadata", "annotations")
		specIndep := topIndep ||
			podAnns[annIndependentTasks] == "true" ||
			(podIndepOptIn && strings.EqualFold(strings.TrimSpace(rType), strings.TrimSpace(podReplicaType)))

		replicas, hasRep, _ := unstructured.NestedInt64(specMap, "replicas")
		if !hasRep || replicas < 0 {
			replicas = 1
		}
		isWorker := strings.EqualFold(strings.TrimSpace(rType), "worker")
		hasIndexedLabel := strings.TrimSpace(podLabels[workload.LabelCompletionIndex]) != ""
		if specIndep {
			// PyTorchJob Worker replicas without Indexed pod index labels must NOT bypass gang checks.
			if isWorker && replicas > 0 && (replicas > 1 || hasMaster) && !hasIndexedLabel {
				if multiReason == "" {
					multiReason = fmt.Sprintf("PyTorchJob %s Worker replicaSpec sets %s=true (replicas=%d, hasMaster=%t) without Indexed pod index labels (%s); PyTorchJob Worker gangs cannot bypass multi-node checks",
						ptj.GetName(), annIndependentTasks, replicas, hasMaster, workload.LabelCompletionIndex)
				}
				anyEnabled = true
			}
			totalReplicas += replicas
			continue
		}
		if replicas > 0 {
			hasNonIndepSpec = true
		}
		if replicas > 1 && multiReason == "" {
			multiReason = fmt.Sprintf("PyTorchJob %s %s has replicas=%d (>1 pod); Hibernaut supports single-node workloads only", ptj.GetName(), rType, replicas)
		}
		totalReplicas += replicas
	}
	if !anyEnabled {
		return false, ""
	}
	if multiReason != "" {
		return true, multiReason
	}
	if hasNonIndepSpec && totalReplicas > 1 {
		return true, fmt.Sprintf("PyTorchJob %s has %d total distributed pods (Master+Worker); Hibernaut supports single-node workloads only", ptj.GetName(), totalReplicas)
	}
	return false, ""
}

func isMultiPodPyTorchJob(ptj *unstructured.Unstructured) (bool, string) {
	return isMultiPodPyTorchJobWithPodOptIn(ptj, "", false)
}

func isMultiPodJobWithPodOptIn(job *batchv1.Job, podIndepOptIn bool) (bool, string) {
	if job == nil {
		return false, ""
	}
	parallelism := ptr.Deref(job.Spec.Parallelism, 1)
	completions := ptr.Deref(job.Spec.Completions, 1)
	if job.Annotations[annIndependentTasks] == "true" || job.Spec.Template.Annotations[annIndependentTasks] == "true" || podIndepOptIn {
		if parallelism > 1 || completions > 1 {
			isIndexed := job.Spec.CompletionMode != nil && *job.Spec.CompletionMode == batchv1.IndexedCompletion
			if !isIndexed {
				mode := string(batchv1.NonIndexedCompletion)
				if job.Spec.CompletionMode != nil && strings.TrimSpace(string(*job.Spec.CompletionMode)) != "" {
					mode = string(*job.Spec.CompletionMode)
				}
				return true, fmt.Sprintf("Job %s sets %s=true with parallelism=%d completions=%d and completionMode=%s; %s=true on multi-pod Jobs requires spec.completionMode: Indexed",
					job.Name, annIndependentTasks, parallelism, completions, mode, annIndependentTasks)
			}
		}
		return false, ""
	}
	if parallelism > 1 {
		return true, fmt.Sprintf("Job %s has parallelism=%d (>1 concurrent pod); Hibernaut supports single-node workloads only (set %s=true with spec.completionMode: Indexed only for independent single-node array tasks)", job.Name, parallelism, annIndependentTasks)
	}
	return false, ""
}

func isMultiPodJob(job *batchv1.Job) (bool, string) {
	return isMultiPodJobWithPodOptIn(job, false)
}

func (c *Controller) detectMultiPodDistributedWorkload(ctx context.Context, pod *corev1.Pod, target workload.Target, hasTarget bool) (bool, string, events.ObjectRef) {
	if pod == nil || isStampedGangPod(pod) {
		return false, "", events.ObjectRef{}
	}
	podIndep := pod.Annotations[annIndependentTasks] == "true"
	// Always enforce multi-node env checks (WORLD_SIZE / NNODES > 1 across pods)
	// and parent CR inspection even when pod.Annotations carries independent-tasks=true.
	if multiEnv, reason := podHasMultiNodeEnv(pod); multiEnv {
		return true, reason + "; bypassing Hibernaut mutation so multi-node networking is not disrupted", events.ObjectRef{}
	}
	if multiLWS, reason := workload.IsMultiWorkerLWSPod(pod); multiLWS {
		return true, reason + "; bypassing Hibernaut mutation so multi-worker LWS gang networking is not disrupted", events.ObjectRef{}
	}
	if multiArgs, reason := workload.PodHasMultiNodeArgs(pod); multiArgs {
		return true, reason + "; bypassing Hibernaut mutation so multi-node networking is not disrupted", events.ObjectRef{}
	}
	if !hasTarget {
		return false, "", events.ObjectRef{}
	}

	switch target.WorkloadKind {
	case workload.KindJobSet:
		// Always inspect the parent JobSet so NonIndexed multi-pod
		// replicatedJobs or non-independent sibling replicatedJobs cannot bypass gang checks.
		fetchedParent := false
		js, jsState := c.getCachedOptionalGVRWithState(jobSetGVR, target.Namespace, target.WorkloadName)
		if js == nil && jsState != optionalCRDStateForbidden {
			if whDyn := c.webhookDynamicClient(); whDyn != nil {
				if fetched, err := whDyn.Resource(jobSetGVR).Namespace(target.Namespace).Get(ctx, target.WorkloadName, metav1.GetOptions{}); err == nil {
					js = fetched
				}
			}
		}
		if js != nil {
			fetchedParent = true
			podRJ := strings.TrimSpace(pod.Labels[workload.LabelReplicatedJobName])
			if multi, msg := isMultiPodJobSetWithPodOptIn(js, podRJ, podIndep); multi {
				return true, msg, events.RefFromUnstructured(js, "jobset.x-k8s.io/v1alpha2", workload.KindJobSet)
			}
		}
		if !fetchedParent && !podIndep {
			if idxStr := strings.TrimSpace(pod.Labels[workload.LabelJobIndex]); idxStr != "" && idxStr != "0" {
				return true, fmt.Sprintf("JobSet %s pod has job-index=%s (>1 replica); bypassing Hibernaut single-node mutation", target.WorkloadName, idxStr),
					events.ObjectRef{APIVersion: "jobset.x-k8s.io/v1alpha2", Kind: workload.KindJobSet, Namespace: target.Namespace, Name: target.WorkloadName}
			}
		}
	case workload.KindPyTorchJob:
		fetchedParent := false
		var wantUID types.UID
		if ref, ok := workload.FindControllerOwnerRef(pod, workload.KindPyTorchJob); ok && ref.Name == target.WorkloadName {
			wantUID = ref.UID
		}
		ptj, ptjState := c.getCachedOptionalGVRWithState(pyTorchJobGVR, target.Namespace, target.WorkloadName)
		if ptj != nil && wantUID != "" && ptj.GetUID() != wantUID {
			ptj = nil
		}
		if ptj == nil && ptjState != optionalCRDStateForbidden {
			if whDyn := c.webhookDynamicClient(); whDyn != nil {
				if fetched, err := whDyn.Resource(pyTorchJobGVR).Namespace(target.Namespace).Get(ctx, target.WorkloadName, metav1.GetOptions{}); err == nil {
					ptj = fetched
				}
			}
		}
		podRepType := strings.TrimSpace(pod.Labels[workload.LabelPyTorchReplicaType])
		if ptj != nil {
			fetchedParent = true
			if multi, msg := isMultiPodPyTorchJobWithPodOptIn(ptj, podRepType, podIndep); multi {
				return true, msg, events.RefFromUnstructured(ptj, "kubeflow.org/v1", workload.KindPyTorchJob)
			}
		}
		if !fetchedParent {
			if strings.EqualFold(podRepType, "worker") && strings.TrimSpace(pod.Labels[workload.LabelCompletionIndex]) == "" {
				return true, fmt.Sprintf("PyTorchJob %s has Worker pods without Indexed completion labels; bypassing Hibernaut single-node mutation", target.WorkloadName),
					events.ObjectRef{APIVersion: "kubeflow.org/v1", Kind: workload.KindPyTorchJob, Namespace: target.Namespace, Name: target.WorkloadName}
			}
			if !podIndep {
				if idxStr := strings.TrimSpace(pod.Labels[workload.LabelPyTorchReplicaIndex]); idxStr != "" && idxStr != "0" {
					return true, fmt.Sprintf("PyTorchJob %s pod has replica-index=%s (>1 replica); bypassing Hibernaut single-node mutation", target.WorkloadName, idxStr),
						events.ObjectRef{APIVersion: "kubeflow.org/v1", Kind: workload.KindPyTorchJob, Namespace: target.Namespace, Name: target.WorkloadName}
				}
			}
		}
	case workload.KindJob:
		var wantUID types.UID
		if ref, ok := workload.FindControllerOwnerRef(pod, workload.KindJob); ok && ref.Name == target.WorkloadName {
			wantUID = ref.UID
		}
		job := c.getCachedJobReadOnly(target.Namespace, target.WorkloadName)
		if job != nil && wantUID != "" && job.UID != wantUID {
			job = nil
		}
		if job == nil {
			if kubeClient := c.webhookKubeClient(); kubeClient != nil {
				if fetched, err := kubeClient.BatchV1().Jobs(target.Namespace).Get(ctx, target.WorkloadName, metav1.GetOptions{}); err == nil {
					job = fetched
				}
			}
		}
		if job != nil {
			if multi, msg := isMultiPodJobWithPodOptIn(job, podIndep); multi {
				return true, msg, events.ObjectRef{APIVersion: "batch/v1", Kind: workload.KindJob, Namespace: job.Namespace, Name: job.Name, UID: job.UID}
			}
		}
	}
	return false, "", events.ObjectRef{}
}

func (c *Controller) emitMultiNodeWarningOnce(ctx context.Context, key, msg string, refs ...events.ObjectRef) {
	if !c.canEmitEvents() {
		return
	}
	now := c.now()
	c.warnMu.Lock()
	if c.multiNodeWarned == nil {
		c.multiNodeWarned = make(map[string]time.Time)
	}
	last, seen := c.multiNodeWarned[key]
	if seen && now.Sub(last) < 10*time.Minute {
		c.warnMu.Unlock()
		return
	}
	c.multiNodeWarned[key] = now
	c.warnMu.Unlock()

	c.log.Info("Skipping unsupported multi-pod distributed workload", "workload", key, "reason", msg)
	c.emitEvent(ctx, corev1.EventTypeWarning, events.ReasonMultiNodeUnsupported, msg, refs...)
}

func buildInjectedInitSecurityContext(podSecCtx *corev1.PodSecurityContext) *corev1.SecurityContext {
	runAsUser := int64(65532)
	if podSecCtx != nil && podSecCtx.RunAsUser != nil && *podSecCtx.RunAsUser > 0 {
		runAsUser = *podSecCtx.RunAsUser
	}
	return &corev1.SecurityContext{
		RunAsNonRoot:             ptr.To(true),
		RunAsUser:                ptr.To(runAsUser),
		AllowPrivilegeEscalation: ptr.To(false),
		ReadOnlyRootFilesystem:   ptr.To(true),
		Capabilities: &corev1.Capabilities{
			Drop: []corev1.Capability{"ALL"},
		},
	}
}

func (c *Controller) isNodeCurrentlyReady(ctx context.Context, nodeName string) bool {
	nodeName = strings.TrimSpace(nodeName)
	if c == nil || nodeName == "" {
		return false
	}
	node := c.getCachedNode(nodeName)
	if node == nil {
		kubeClient := c.webhookKubeClient()
		if kubeClient == nil {
			return false
		}
		fetched, err := kubeClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil || fetched == nil {
			return false
		}
		node = fetched
	}
	if node.DeletionTimestamp != nil {
		return false
	}
	for _, cond := range node.Status.Conditions {
		if cond.Type == corev1.NodeReady {
			return cond.Status == corev1.ConditionTrue
		}
	}
	return false
}

func (c *Controller) recordObservedNodeDriver(nodeName, driver string) {
	nodeName = strings.TrimSpace(nodeName)
	driver = strings.TrimSpace(driver)
	if c == nil || nodeName == "" || !workload.IsNumericDriverVersion(driver) {
		return
	}
	c.nodeObservedDriversMu.Lock()
	if c.nodeObservedDrivers == nil {
		c.nodeObservedDrivers = make(map[string]string)
	}
	c.nodeObservedDrivers[nodeName] = driver
	c.nodeObservedDriversMu.Unlock()
}

func (c *Controller) snapshotObservedDrivers() map[string]string {
	if c == nil {
		return nil
	}
	c.nodeObservedDriversMu.RLock()
	defer c.nodeObservedDriversMu.RUnlock()
	if len(c.nodeObservedDrivers) == 0 {
		return nil
	}
	out := make(map[string]string, len(c.nodeObservedDrivers))
	for k, v := range c.nodeObservedDrivers {
		out[k] = v
	}
	return out
}

func (c *Controller) pruneObservedNodeDrivers(nodes []*corev1.Node, keepNode string) {
	if c == nil {
		return
	}
	c.nodeObservedDriversMu.RLock()
	mapLen := len(c.nodeObservedDrivers)
	c.nodeObservedDriversMu.RUnlock()
	if mapLen <= 512 {
		return
	}
	live := make(map[string]bool, len(nodes)+1)
	for _, n := range nodes {
		if n != nil && n.Name != "" {
			live[n.Name] = true
		}
	}
	if keepNode = strings.TrimSpace(keepNode); keepNode != "" {
		live[keepNode] = true
	}
	c.nodeObservedDriversMu.Lock()
	for name := range c.nodeObservedDrivers {
		if !live[name] {
			delete(c.nodeObservedDrivers, name)
		}
	}
	c.nodeObservedDriversMu.Unlock()
}

func (c *Controller) reportNodeGPUDriverScoped(ctx context.Context, verifiedNode, rawDriver string) error {
	verifiedNode = strings.TrimSpace(verifiedNode)
	driver := strings.TrimSpace(rawDriver)
	if verifiedNode == "" {
		return newAgentActionDenial(agentActionDenyNodeScope, "forbidden: empty verified node")
	}
	if !workload.IsNumericDriverVersion(driver) {
		return fmt.Errorf("invalid GPU driver version %q: must be numeric version string", rawDriver)
	}
	c.recordObservedNodeDriver(verifiedNode, driver)

	kubeClient := c.webhookKubeClient()
	if kubeClient == nil {
		return nil
	}
	if cached := c.getCachedNode(verifiedNode); cached != nil {
		if strings.TrimSpace(cached.Annotations[workload.AnnotationObservedGPUDriverVersion]) == driver {
			return nil
		}
	} else {
		liveNode, err := kubeClient.CoreV1().Nodes().Get(ctx, verifiedNode, metav1.GetOptions{})
		if err != nil {
			if apierrors.IsNotFound(err) {
				return nil
			}
			return err
		}
		if strings.TrimSpace(liveNode.Annotations[workload.AnnotationObservedGPUDriverVersion]) == driver {
			return nil
		}
	}

	patchPayload := map[string]interface{}{
		"metadata": map[string]interface{}{
			"annotations": map[string]string{
				workload.AnnotationObservedGPUDriverVersion: driver,
			},
		},
	}
	patchBytes, err := json.Marshal(patchPayload)
	if err != nil {
		return err
	}
	_, err = kubeClient.CoreV1().Nodes().Patch(ctx, verifiedNode, types.MergePatchType, patchBytes, metav1.PatchOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	return err
}

func (c *Controller) checkPoolKernelDriverCompatScoped(ctx context.Context, verifiedNode string, req internalauth.AgentActionRequest) (bool, error) {
	ns := strings.TrimSpace(req.PodNamespace)
	podName := strings.TrimSpace(req.PodName)
	wantKernel := strings.TrimSpace(req.WantKernel)
	wantDriver := strings.TrimSpace(req.WantDriver)
	if ns == "" || podName == "" {
		return false, fmt.Errorf("missing pod namespace or name")
	}
	if c.isProtectedNamespace(ns) {
		return false, newAgentActionDenial(agentActionDenyPolicy, "forbidden namespace %q", ns)
	}
	if workload.IsNumericDriverVersion(req.CallerNodeDriver) {
		c.recordObservedNodeDriver(verifiedNode, req.CallerNodeDriver)
	}
	if wantKernel == "" && wantDriver == "" {
		return false, nil
	}
	kubeClient := c.webhookKubeClient()
	if kubeClient == nil {
		return false, fmt.Errorf("kubernetes client unavailable")
	}
	livePod := c.getCachedPodReadOnly(ns, podName)
	if livePod == nil {
		fetched, err := kubeClient.CoreV1().Pods(ns).Get(ctx, podName, metav1.GetOptions{})
		if err != nil {
			if apierrors.IsNotFound(err) {
				return false, nil
			}
			return false, err
		}
		livePod = fetched
	}
	if strings.TrimSpace(livePod.Spec.NodeName) != verifiedNode {
		return false, newAgentActionDenial(agentActionDenyNodeScope, "forbidden: pod %s/%s is scheduled on %q, not caller node %q", ns, podName, livePod.Spec.NodeName, verifiedNode)
	}
	if req.ExpectedPodUID != "" && string(livePod.UID) != strings.TrimSpace(req.ExpectedPodUID) {
		return false, nil
	}
	if !workload.PodRequestsGPUs(livePod) && wantKernel == "" {
		return false, nil
	}
	var nodes []*corev1.Node
	if c.listersReady() {
		c.informersMu.RLock()
		nl := c.nodeLister
		nsync := c.nodeInformerSynced
		c.informersMu.RUnlock()
		if nl != nil && nsync != nil && nsync() {
			nodes, _ = nl.List(labels.Everything())
		}
	}
	if len(nodes) == 0 {
		list, err := kubeClient.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
		if err != nil || list == nil {
			return false, err
		}
		for i := range list.Items {
			nodes = append(nodes, &list.Items[i])
		}
	}
	c.pruneObservedNodeDrivers(nodes, verifiedNode)
	var ccObj *unstructured.Unstructured
	if livePod.Spec.NodeSelector != nil {
		if ccName := strings.TrimSpace(livePod.Spec.NodeSelector["cloud.google.com/compute-class"]); ccName != "" {
			ccObj = c.lookupComputeClassObject(ctx, ccName)
		}
	}
	allMismatch := workload.EvaluateClusterWideKernelOrDriverSkew(
		nodes,
		livePod,
		ccObj,
		wantKernel,
		wantDriver,
		verifiedNode,
		req.CallerNodeKernel,
		req.CallerNodeDriver,
		c.snapshotObservedDrivers(),
		c.effectiveCPUAgentNodeSelector(),
	)
	return allMismatch, nil
}

const (
	recentAgentAuthTTL       = 10 * time.Minute
	annAuthorizedGC          = "hibernaut.gke.io/authorized-gc"
	annRecordedGCSnapshots   = "hibernaut.gke.io/recorded-gc-snapshots"
	maxAuthorizedGCNodes     = 16
	maxAuthorizedGCSnapshots = 32
	maxRecordedGCSnapshots   = 64
	maxHibernautStatusMsgLen = 4096
)

type persistedNodeGCAuth struct {
	ExpiresUnix int64    `json:"exp"`
	SnapshotIDs []string `json:"snaps,omitempty"`
}

type persistedGCAuthState struct {
	Nodes    map[string]persistedNodeGCAuth `json:"nodes,omitempty"`
	KnownIDs []string                       `json:"known,omitempty"`
}

func podRestoreFromSnapshotID(pod *corev1.Pod) string {
	if pod == nil || pod.Annotations == nil {
		return ""
	}
	raw := strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(pod.Annotations[annRestoreFrom]), pendingRestorePrefix))
	if raw == "" || !gcsstore.IsValidSnapshotID(raw) {
		return ""
	}
	return raw
}

func appendBoundedUniqueSnapshotIDs(existing []string, maxLen int, incoming ...string) []string {
	out := make([]string, 0, len(existing)+len(incoming))
	seen := make(map[string]bool, len(existing)+len(incoming))
	for _, raw := range existing {
		id := strings.TrimSpace(raw)
		if id == "" || !gcsstore.IsValidSnapshotID(id) || seen[id] {
			continue
		}
		seen[id] = true
		out = append(out, id)
	}
	for _, raw := range incoming {
		id := strings.TrimSpace(raw)
		if id == "" || !gcsstore.IsValidSnapshotID(id) {
			continue
		}
		if seen[id] {
			idx := slices.Index(out, id)
			if idx >= 0 {
				out = slices.Delete(out, idx, idx+1)
			}
		} else {
			seen[id] = true
		}
		out = append(out, id)
	}
	if maxLen > 0 && len(out) > maxLen {
		out = out[len(out)-maxLen:]
	}
	return out
}

func parseCommaSeparatedSnapshotIDs(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	return appendBoundedUniqueSnapshotIDs(nil, 0, parts...)
}

func collectHibernautSnapshotIDs(sm *unstructured.Unstructured, extraIDs ...string) []string {
	var candidates []string
	candidates = append(candidates, extraIDs...)
	if sm != nil {
		for _, field := range []string{
			"lastSnapshotID",
			"previousSnapshotID",
			"inProgressSnapshotID",
			"restoreTargetSnapshotID",
			"exhaustedSnapshotID",
			"activeRestoreSnapshotID",
		} {
			if v, _, _ := unstructured.NestedString(sm.Object, "status", field); strings.TrimSpace(v) != "" {
				candidates = append(candidates, strings.TrimSpace(v))
			}
		}
		for _, rec := range parseAbandonedSnapshotsFromSM(sm) {
			if rec.snapID != "" {
				candidates = append(candidates, rec.snapID)
			}
		}
		if anns := sm.GetAnnotations(); anns != nil {
			candidates = append(candidates, parseCommaSeparatedSnapshotIDs(anns[annExpiredSnapshotID])...)
		}
	}
	return appendBoundedUniqueSnapshotIDs(nil, maxAuthorizedGCSnapshots, candidates...)
}

func parsePersistedGCAuthState(raw string, nowUnix int64) persistedGCAuthState {
	var state persistedGCAuthState
	if strings.TrimSpace(raw) != "" {
		_ = json.Unmarshal([]byte(raw), &state)
	}
	if len(state.Nodes) > 0 {
		cleaned := make(map[string]persistedNodeGCAuth, len(state.Nodes))
		for node, entry := range state.Nodes {
			node = strings.TrimSpace(node)
			if node == "" || entry.ExpiresUnix <= nowUnix {
				continue
			}
			entry.SnapshotIDs = appendBoundedUniqueSnapshotIDs(nil, maxAuthorizedGCSnapshots, entry.SnapshotIDs...)
			cleaned[node] = entry
		}
		state.Nodes = cleaned
	}
	state.KnownIDs = appendBoundedUniqueSnapshotIDs(nil, maxAuthorizedGCSnapshots, state.KnownIDs...)
	return state
}

func (c *Controller) persistAuthorizedGCOnHibernaut(ctx context.Context, ns, smName, verifiedNode string, extraSnapIDs ...string) {
	if c == nil {
		return
	}
	c.persistAuthorizedGCOnHibernautWithClient(ctx, c.webhookDynamicClient(), ns, smName, verifiedNode, extraSnapIDs...)
}

var errHibernautUIDReplaced = errors.New("Hibernaut UID replaced")

type hibernautUIDReplacedError struct {
	msg  string
	live *unstructured.Unstructured
}

func (e *hibernautUIDReplacedError) Error() string { return e.msg }
func (e *hibernautUIDReplacedError) Unwrap() error { return errHibernautUIDReplaced }

func newHibernautUIDReplacedError(live *unstructured.Unstructured, format string, args ...any) error {
	return &hibernautUIDReplacedError{msg: fmt.Sprintf(format, args...), live: live}
}

func observedReplacementOr(err error, fallbacks ...*unstructured.Unstructured) *unstructured.Unstructured {
	var repErr *hibernautUIDReplacedError
	if errors.As(err, &repErr) && repErr.live != nil {
		return repErr.live
	}
	for _, fb := range fallbacks {
		if fb != nil {
			return fb
		}
	}
	return nil
}

func hibernautUIDChanged(expected, got types.UID) bool {
	return (expected != "" || got != "") && got != expected
}

func (c *Controller) persistAuthorizedGCOnHibernautWithClient(ctx context.Context, dynClient dynamic.Interface, ns, smName, verifiedNode string, extraSnapIDs ...string) *unstructured.Unstructured {
	updated, _, _ := c.persistAuthorizedGCOnHibernautImpl(ctx, dynClient, ns, smName, "", false, verifiedNode, extraSnapIDs...)
	return updated
}

// persistAuthorizedGCOnHibernautForUIDWithClient refreshes GC authorization only
// while the live Hibernaut UID matches expectedUID (empty expectedUID is not a
// wildcard). On UID replacement it returns (live, true, nil) without mutating
// node authorization state or the replacement CR; on NotFound it returns
// (nil, true, err) so callers abort downstream sync and deletion.
func (c *Controller) persistAuthorizedGCOnHibernautForUIDWithClient(ctx context.Context, dynClient dynamic.Interface, ns, smName string, expectedUID types.UID, verifiedNode string, extraSnapIDs ...string) (*unstructured.Unstructured, bool, error) {
	return c.persistAuthorizedGCOnHibernautImpl(ctx, dynClient, ns, smName, expectedUID, true, verifiedNode, extraSnapIDs...)
}

func (c *Controller) persistAuthorizedGCOnHibernautImpl(ctx context.Context, dynClient dynamic.Interface, ns, smName string, expectedUID types.UID, checkUID bool, verifiedNode string, extraSnapIDs ...string) (*unstructured.Unstructured, bool, error) {
	ns = strings.TrimSpace(ns)
	smName = strings.TrimSpace(smName)
	verifiedNode = strings.TrimSpace(verifiedNode)
	if c == nil || ns == "" || smName == "" {
		return nil, false, nil
	}
	if isNilDynamicClient(dynClient) {
		if verifiedNode != "" {
			c.rememberAuthorizedNodeForHibernaut(ns, smName, verifiedNode)
		}
		return nil, false, nil
	}
	now := c.now()
	nowUnix := now.Unix()
	expUnix := now.Add(recentAgentAuthTTL).Unix()
	for attempt := 0; attempt < 3; attempt++ {
		sm, err := dynClient.Resource(hibernautGVR).Namespace(ns).Get(ctx, smName, metav1.GetOptions{})
		if err != nil || sm == nil {
			return nil, checkUID && apierrors.IsNotFound(err), err
		}
		if checkUID && hibernautUIDChanged(expectedUID, sm.GetUID()) {
			return sm, true, nil
		}
		curPhase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
		curCurrent, _, _ := unstructured.NestedString(sm.Object, "status", "currentNode")
		curTarget, _, _ := unstructured.NestedString(sm.Object, "status", "targetNode")
		curPhase = strings.TrimSpace(curPhase)
		curCurrent = strings.TrimSpace(curCurrent)
		curTarget = strings.TrimSpace(curTarget)

		curAnns := sm.GetAnnotations()
		var prevRaw string
		if curAnns != nil {
			prevRaw = curAnns[annAuthorizedGC]
		}
		state := parsePersistedGCAuthState(prevRaw, nowUnix)

		var bindNodes []string
		var snapIDs []string
		if verifiedNode != "" {
			// Never grant node-level GC bindings on terminal CRs.
			if curPhase == "Completed" || curPhase == "Failed" {
				return nil, false, nil
			}
			// Never copy another active holder node's snapshots into state.Nodes[verifiedNode].
			if curCurrent != "" && curCurrent != verifiedNode && curTarget != verifiedNode {
				return nil, false, nil
			}
			if curCurrent == verifiedNode || curTarget == verifiedNode {
				c.rememberAuthorizedNodeForHibernaut(ns, smName, verifiedNode)
				snapIDs = collectHibernautSnapshotIDs(sm, extraSnapIDs...)
				bindNodes = append(bindNodes, verifiedNode)
			} else {
				// Either another node is the active targetNode or both currentNode and targetNode
				// are empty: never harvest sm's other snapshots into state.Nodes[verifiedNode],
				// and filter extraSnapIDs strictly to IDs already known on sm.
				smKnown := make(map[string]bool, 16)
				for _, id := range collectHibernautSnapshotIDs(sm) {
					smKnown[id] = true
				}
				for _, id := range state.KnownIDs {
					smKnown[id] = true
				}
				var filtered []string
				for _, rawID := range extraSnapIDs {
					id := strings.TrimSpace(rawID)
					if id != "" && smKnown[id] {
						filtered = append(filtered, id)
					}
				}
				snapIDs = appendBoundedUniqueSnapshotIDs(nil, maxAuthorizedGCSnapshots, filtered...)
				if len(snapIDs) == 0 {
					return nil, false, nil
				}
				if curTarget == "" {
					c.rememberAuthorizedNodeForHibernaut(ns, smName, verifiedNode)
				}
				bindNodes = append(bindNodes, verifiedNode)
			}
		} else {
			snapIDs = collectHibernautSnapshotIDs(sm, extraSnapIDs...)
			if curPhase != "Completed" && curPhase != "Failed" {
				if curCurrent != "" {
					bindNodes = append(bindNodes, curCurrent)
				}
				if curTarget != "" && !slices.Contains(bindNodes, curTarget) {
					bindNodes = append(bindNodes, curTarget)
				}
			}
		}

		state.KnownIDs = appendBoundedUniqueSnapshotIDs(state.KnownIDs, maxAuthorizedGCSnapshots, snapIDs...)

		if len(bindNodes) > 0 {
			if state.Nodes == nil {
				state.Nodes = make(map[string]persistedNodeGCAuth, len(bindNodes))
			}
			for _, n := range bindNodes {
				entry := state.Nodes[n]
				entry.ExpiresUnix = expUnix
				entry.SnapshotIDs = appendBoundedUniqueSnapshotIDs(entry.SnapshotIDs, maxAuthorizedGCSnapshots, snapIDs...)
				state.Nodes[n] = entry
			}
			for len(state.Nodes) > maxAuthorizedGCNodes {
				var oldestNode string
				var oldestExp int64 = math.MaxInt64
				for k, v := range state.Nodes {
					if slices.Contains(bindNodes, k) {
						continue
					}
					if v.ExpiresUnix < oldestExp || (v.ExpiresUnix == oldestExp && (oldestNode == "" || k < oldestNode)) {
						oldestNode = k
						oldestExp = v.ExpiresUnix
					}
				}
				if oldestNode == "" {
					break
				}
				delete(state.Nodes, oldestNode)
			}
		}
		if len(state.Nodes) == 0 && len(state.KnownIDs) == 0 {
			return nil, false, nil
		}
		encodedBytes, mErr := json.Marshal(state)
		if mErr != nil {
			return nil, false, mErr
		}
		encoded := string(encodedBytes)
		if encoded == prevRaw {
			return nil, false, nil
		}
		smCopy := sm.DeepCopy()
		anns := smCopy.GetAnnotations()
		if anns == nil {
			anns = make(map[string]string, 1)
		}
		anns[annAuthorizedGC] = encoded
		smCopy.SetAnnotations(anns)
		if updated, uErr := dynClient.Resource(hibernautGVR).Namespace(ns).Update(ctx, smCopy, metav1.UpdateOptions{}); uErr == nil {
			if checkUID && updated != nil && hibernautUIDChanged(expectedUID, updated.GetUID()) {
				return updated, true, nil
			}
			return updated, false, nil
		} else if !apierrors.IsConflict(uErr) {
			return nil, checkUID && apierrors.IsNotFound(uErr), uErr
		}
	}
	return nil, false, nil
}

// refreshActiveHolderGCAuthIfNeeded refreshes annAuthorizedGC's node lease ONLY for the
// current active holder node (curCurrent while actively running/resumed/restoring/snapshotting,
// or curTarget when curCurrent == "" during Migrating/Restoring/Pending image pulls/restores)
// when active snapshot IDs exist and the lease is missing, nearing expiry (<= half TTL remaining),
// or missing a current snapshot ID. This prevents >10m steady-state runs or >10m image pulls
// from losing GC authorization for their own snapshots without ever granting cross-node privileges.
func (c *Controller) refreshActiveHolderGCAuthIfNeeded(ctx context.Context, dynClient dynamic.Interface, sm *unstructured.Unstructured, activeNode string) *unstructured.Unstructured {
	if c == nil || isNilDynamicClient(dynClient) || sm == nil || sm.GetDeletionTimestamp() != nil {
		return sm
	}
	activeNode = strings.TrimSpace(activeNode)
	if activeNode == "" {
		return sm
	}
	curCurrent, _, _ := unstructured.NestedString(sm.Object, "status", "currentNode")
	curTarget, _, _ := unstructured.NestedString(sm.Object, "status", "targetNode")
	curCurrent = strings.TrimSpace(curCurrent)
	curTarget = strings.TrimSpace(curTarget)
	phase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
	phase = strings.TrimSpace(phase)
	holderMatch := false
	if curCurrent != "" {
		holderMatch = curCurrent == activeNode &&
			(phase == "Running" || phase == "Running (ColdRestart)" || phase == "Resumed" || phase == "Snapshotting" || phase == "Restoring")
	} else if curTarget != "" {
		holderMatch = curTarget == activeNode &&
			(phase == "Migrating" || phase == "Restoring" || phase == "Pending")
	}
	if !holderMatch {
		return sm
	}
	lastSnap, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotID")
	prevSnap, _, _ := unstructured.NestedString(sm.Object, "status", "previousSnapshotID")
	restoreTargetSnap, _, _ := unstructured.NestedString(sm.Object, "status", "restoreTargetSnapshotID")
	lastSnap = strings.TrimSpace(lastSnap)
	prevSnap = strings.TrimSpace(prevSnap)
	restoreTargetSnap = strings.TrimSpace(restoreTargetSnap)
	if lastSnap == "" && prevSnap == "" && restoreTargetSnap == "" {
		return sm
	}
	nowUnix := c.now().Unix()
	var prevRaw string
	if anns := sm.GetAnnotations(); anns != nil {
		prevRaw = anns[annAuthorizedGC]
	}
	state := parsePersistedGCAuthState(prevRaw, nowUnix)
	entry, ok := state.Nodes[activeNode]
	refreshWindowSec := int64((recentAgentAuthTTL / 2).Seconds())
	needsRefresh := !ok ||
		(entry.ExpiresUnix-nowUnix) <= refreshWindowSec ||
		(lastSnap != "" && !slices.Contains(entry.SnapshotIDs, lastSnap)) ||
		(prevSnap != "" && !slices.Contains(entry.SnapshotIDs, prevSnap)) ||
		(restoreTargetSnap != "" && !slices.Contains(entry.SnapshotIDs, restoreTargetSnap))
	if !needsRefresh {
		return sm
	}
	if refreshed, replaced, _ := c.persistAuthorizedGCOnHibernautForUIDWithClient(ctx, dynClient, sm.GetNamespace(), sm.GetName(), sm.GetUID(), activeNode); replaced || refreshed != nil {
		return refreshed
	}
	if refreshed, gErr := dynClient.Resource(hibernautGVR).Namespace(sm.GetNamespace()).Get(ctx, sm.GetName(), metav1.GetOptions{}); gErr == nil && refreshed != nil {
		return refreshed
	}
	return sm
}

func isSnapshotIDRecordedInGCMessage(curMsg, snapID string) bool {
	snapID = strings.TrimSpace(snapID)
	if snapID == "" || !strings.Contains(curMsg, "[GC: deleted") {
		return false
	}
	rest := curMsg
	for {
		idx := strings.Index(rest, "[GC: deleted")
		if idx < 0 {
			return false
		}
		rest = rest[idx:]
		end := strings.IndexByte(rest, ']')
		var seg string
		if end >= 0 {
			seg = rest[:end+1]
			rest = rest[end+1:]
		} else {
			seg = rest
			rest = ""
		}
		const marker = "snapshot(s) "
		if mIdx := strings.Index(seg, marker); mIdx >= 0 {
			idPart := seg[mIdx+len(marker):]
			if pIdx := strings.Index(idPart, " ("); pIdx >= 0 {
				idPart = idPart[:pIdx]
			} else {
				idPart = strings.TrimSuffix(idPart, "]")
			}
			for _, tok := range strings.Split(idPart, ",") {
				if strings.TrimSpace(tok) == snapID {
					return true
				}
			}
		}
		if rest == "" {
			return false
		}
	}
}

func clampAddInt64(a, b int64) int64 {
	if b <= 0 {
		return a
	}
	if a > math.MaxInt64-b {
		return math.MaxInt64
	}
	return a + b
}

func truncateUTF8Bytes(s string, maxBytes int) string {
	if maxBytes <= 0 {
		return ""
	}
	if len(s) <= maxBytes {
		return s
	}
	s = s[:maxBytes]
	for len(s) > 0 && !utf8.ValidString(s) {
		s = s[:len(s)-1]
	}
	return s
}

func appendBoundedHibernautStatusMessage(curMsg, note string, maxBytes int) string {
	note = strings.TrimSpace(note)
	if note == "" {
		return truncateUTF8Bytes(curMsg, maxBytes)
	}
	if maxBytes <= 0 {
		maxBytes = maxHibernautStatusMsgLen
	}
	note = truncateUTF8Bytes(note, maxBytes)
	if curMsg == "" {
		return note
	}
	if len(curMsg)+1+len(note) <= maxBytes {
		return curMsg + " " + note
	}
	budget := maxBytes - 1 - len(note)
	if budget <= 0 {
		return note
	}
	prefix := strings.TrimRight(truncateUTF8Bytes(curMsg, budget), " ")
	if prefix == "" {
		return note
	}
	return prefix + " " + note
}

func (c *Controller) rememberAuthorizedNodeForHibernaut(ns, smName, verifiedNode string) {
	ns = strings.TrimSpace(ns)
	smName = strings.TrimSpace(smName)
	verifiedNode = strings.TrimSpace(verifiedNode)
	if c == nil || ns == "" || smName == "" || verifiedNode == "" {
		return
	}
	now := c.now()
	c.recentAgentAuthMu.Lock()
	defer c.recentAgentAuthMu.Unlock()
	if c.recentAgentAuthNodes == nil {
		c.recentAgentAuthNodes = make(map[string]time.Time, 64)
	}
	if len(c.recentAgentAuthNodes) >= 2048 {
		for k, exp := range c.recentAgentAuthNodes {
			if !now.Before(exp) {
				delete(c.recentAgentAuthNodes, k)
			}
		}
		if len(c.recentAgentAuthNodes) >= 2048 {
			clear(c.recentAgentAuthNodes)
		}
	}
	c.recentAgentAuthNodes[ns+"/"+smName+"/"+verifiedNode] = now.Add(recentAgentAuthTTL)
}

func (c *Controller) wasNodeRecentlyAuthorizedForHibernaut(ns, smName, verifiedNode string) bool {
	if c == nil {
		return false
	}
	key := strings.TrimSpace(ns) + "/" + strings.TrimSpace(smName) + "/" + strings.TrimSpace(verifiedNode)
	now := c.now()
	c.recentAgentAuthMu.Lock()
	defer c.recentAgentAuthMu.Unlock()
	exp, ok := c.recentAgentAuthNodes[key]
	if !ok {
		return false
	}
	if !now.Before(exp) {
		delete(c.recentAgentAuthNodes, key)
		return false
	}
	return true
}

func (c *Controller) clearRecentAuthorizedNodesForHibernaut(ns, smName string) {
	if c == nil {
		return
	}
	ns = strings.TrimSpace(ns)
	smName = strings.TrimSpace(smName)
	if ns == "" || smName == "" {
		return
	}
	prefix := ns + "/" + smName + "/"
	c.recentAgentAuthMu.Lock()
	defer c.recentAgentAuthMu.Unlock()
	for k := range c.recentAgentAuthNodes {
		if strings.HasPrefix(k, prefix) {
			delete(c.recentAgentAuthNodes, k)
		}
	}
}

func (c *Controller) unreserveRecordedGCSnapshotIDsBestEffort(ctx context.Context, dynClient dynamic.Interface, ns, smName string, idsToRemove []string) {
	if isNilDynamicClient(dynClient) || len(idsToRemove) == 0 {
		return
	}
	removeSet := make(map[string]bool, len(idsToRemove))
	for _, id := range idsToRemove {
		removeSet[id] = true
	}
	for attempt := 0; attempt < 3; attempt++ {
		sm, err := dynClient.Resource(hibernautGVR).Namespace(ns).Get(ctx, smName, metav1.GetOptions{})
		if err != nil || sm == nil {
			return
		}
		curMsg, _, _ := unstructured.NestedString(sm.Object, "status", "message")
		anns := sm.GetAnnotations()
		if anns == nil || strings.TrimSpace(anns[annRecordedGCSnapshots]) == "" {
			return
		}
		existing := parseCommaSeparatedSnapshotIDs(anns[annRecordedGCSnapshots])
		kept := make([]string, 0, len(existing))
		removedAny := false
		for _, id := range existing {
			if removeSet[id] && !isSnapshotIDRecordedInGCMessage(curMsg, id) {
				removedAny = true
				continue
			}
			kept = append(kept, id)
		}
		if !removedAny {
			return
		}
		smCopy := sm.DeepCopy()
		copyAnns := smCopy.GetAnnotations()
		if copyAnns == nil {
			return
		}
		if len(kept) == 0 {
			delete(copyAnns, annRecordedGCSnapshots)
		} else {
			copyAnns[annRecordedGCSnapshots] = strings.Join(kept, ",")
		}
		if len(copyAnns) == 0 {
			smCopy.SetAnnotations(nil)
		} else {
			smCopy.SetAnnotations(copyAnns)
		}
		if _, uErr := dynClient.Resource(hibernautGVR).Namespace(ns).Update(ctx, smCopy, metav1.UpdateOptions{}); uErr == nil || !apierrors.IsConflict(uErr) {
			return
		}
	}
}

func (c *Controller) recordSnapshotGCScoped(ctx context.Context, verifiedNode string, req internalauth.AgentActionRequest) (bool, error) {
	ns := strings.TrimSpace(req.PodNamespace)
	smName := strings.TrimSpace(req.HibernautName)
	podName := strings.TrimSpace(req.PodName)
	expectedUID := strings.TrimSpace(req.ExpectedPodUID)
	if ns == "" || smName == "" {
		return false, fmt.Errorf("missing podNamespace or hibernautName")
	}
	if c.isProtectedNamespace(ns) {
		return false, newAgentActionDenial(agentActionDenyPolicy, "forbidden namespace %q", ns)
	}
	if req.DeletedObjects < 0 || req.ReclaimedBytes < 0 {
		return false, fmt.Errorf("invalid negative GC stats")
	}
	seenIDs := make(map[string]bool, len(req.SnapshotIDs)+1)
	var cleanIDs []string
	addID := func(raw string) error {
		id := strings.TrimSpace(raw)
		if id == "" || seenIDs[id] {
			return nil
		}
		if !gcsstore.IsValidSnapshotID(id) {
			return fmt.Errorf("invalid snapshotID %q", id)
		}
		seenIDs[id] = true
		cleanIDs = append(cleanIDs, id)
		return nil
	}
	if err := addID(req.SnapshotID); err != nil {
		return false, err
	}
	for _, s := range req.SnapshotIDs {
		if err := addID(s); err != nil {
			return false, err
		}
	}
	if len(cleanIDs) == 0 || len(cleanIDs) > 8 {
		return false, fmt.Errorf("invalid snapshotIds count %d", len(cleanIDs))
	}
	kubeClient := c.webhookKubeClient()
	dynClient := c.webhookDynamicClient()
	if dynClient == nil {
		return false, fmt.Errorf("kubernetes dynamic client unavailable")
	}

	var verifiedLivePod *corev1.Pod
	var livePodSnapID string
	if kubeClient != nil && podName != "" {
		if livePod, pErr := kubeClient.CoreV1().Pods(ns).Get(ctx, podName, metav1.GetOptions{}); pErr == nil && livePod != nil {
			if isHibernautManagedPod(livePod) &&
				livePod.Status.Phase != corev1.PodSucceeded &&
				livePod.Status.Phase != corev1.PodFailed &&
				(expectedUID == "" || string(livePod.UID) == expectedUID) &&
				strings.TrimSpace(livePod.Spec.NodeName) == verifiedNode &&
				(podMatchesMigration(livePod, smName) || strings.TrimSpace(livePod.Annotations[workload.AnnotationOriginalMigration]) == smName) {
				verifiedLivePod = livePod
				livePodSnapID = podRestoreFromSnapshotID(livePod)
			}
		}
	}

	// Phase 1: Validate authorization/confinement and atomically reserve newIDs in
	// annRecordedGCSnapshots via resourceVersion-checked metadata Update BEFORE
	// updating status counters so concurrent requests across HA replicas can never
	// double-count gcDeletedSnapshots or gcReclaimedBytes.
	nowUnix := c.now().Unix()
	var reservedSM *unstructured.Unstructured
	var reservedIDs []string
	for attempt := 0; attempt < 5; attempt++ {
		sm, err := dynClient.Resource(hibernautGVR).Namespace(ns).Get(ctx, smName, metav1.GetOptions{})
		if err != nil {
			if apierrors.IsNotFound(err) {
				return true, nil
			}
			return false, err
		}
		curPhase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
		curActivePod, _, _ := unstructured.NestedString(sm.Object, "status", "activePod")
		curActivePodUID, _, _ := unstructured.NestedString(sm.Object, "status", "activePodUID")
		curCurrent, _, _ := unstructured.NestedString(sm.Object, "status", "currentNode")
		curTarget, _, _ := unstructured.NestedString(sm.Object, "status", "targetNode")
		preemptedNode, _, _ := unstructured.NestedString(sm.Object, "status", "preemptedNode")
		failedNodes, _, _ := unstructured.NestedStringSlice(sm.Object, "status", "failedRestoreNodes")
		incompatNodes, _, _ := unstructured.NestedStringSlice(sm.Object, "status", "incompatibleRestoreNodes")
		rawHostFaultNodes, _, _ := unstructured.NestedSlice(sm.Object, "status", "hostFaultRestoreNodes")
		activeHostFaultNodes := workload.ActiveHostFaultRestoreNodeNames(rawHostFaultNodes, c.now())
		curLastSnap, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotID")
		curPrevSnap, _, _ := unstructured.NestedString(sm.Object, "status", "previousSnapshotID")
		curInProgSnap, _, _ := unstructured.NestedString(sm.Object, "status", "inProgressSnapshotID")
		curRestoreTargetSnap, _, _ := unstructured.NestedString(sm.Object, "status", "restoreTargetSnapshotID")
		curActiveRestoreSnap, _, _ := unstructured.NestedString(sm.Object, "status", "activeRestoreSnapshotID")
		curMsg, _, _ := unstructured.NestedString(sm.Object, "status", "message")
		curPhase = strings.TrimSpace(curPhase)
		curActivePod = strings.TrimSpace(curActivePod)
		curActivePodUID = strings.TrimSpace(curActivePodUID)
		curCurrent = strings.TrimSpace(curCurrent)
		curTarget = strings.TrimSpace(curTarget)
		curLastSnap = strings.TrimSpace(curLastSnap)
		curPrevSnap = strings.TrimSpace(curPrevSnap)
		curInProgSnap = strings.TrimSpace(curInProgSnap)
		curRestoreTargetSnap = strings.TrimSpace(curRestoreTargetSnap)
		curActiveRestoreSnap = strings.TrimSpace(curActiveRestoreSnap)

		var authRaw, recordedRaw string
		if anns := sm.GetAnnotations(); anns != nil {
			authRaw = anns[annAuthorizedGC]
			recordedRaw = anns[annRecordedGCSnapshots]
		}
		authState := parsePersistedGCAuthState(authRaw, nowUnix)
		persistedNodeEntry, persistedNodeValid := authState.Nodes[verifiedNode]

		matchesActivePod := verifiedLivePod != nil &&
			((curActivePodUID != "" && string(verifiedLivePod.UID) == curActivePodUID && (curActivePod == "" || verifiedLivePod.Name == curActivePod)) ||
				(curActivePodUID == "" && curActivePod != "" && verifiedLivePod.Name == curActivePod))
		authorizedByActiveLivePod := verifiedLivePod != nil &&
			!isPodDisowned(verifiedLivePod) &&
			verifiedLivePod.DeletionTimestamp == nil &&
			curPhase != "Completed" &&
			curPhase != "Failed" &&
			podMatchesMigration(verifiedLivePod, smName) &&
			matchesActivePod
		authorizedByDepartingPod := verifiedLivePod != nil && !authorizedByActiveLivePod

		nodeAuthorized := authorizedByActiveLivePod ||
			authorizedByDepartingPod ||
			persistedNodeValid ||
			c.wasNodeRecentlyAuthorizedForHibernaut(ns, smName, verifiedNode) ||
			curCurrent == verifiedNode ||
			curTarget == verifiedNode ||
			strings.TrimSpace(preemptedNode) == verifiedNode ||
			slices.Contains(failedNodes, verifiedNode) ||
			slices.Contains(incompatNodes, verifiedNode) ||
			slices.Contains(activeHostFaultNodes, verifiedNode)
		if !nodeAuthorized {
			return false, newAgentActionDenial(agentActionDenyNodeScope, "forbidden: caller node %q is not authorized to record snapshot GC on %s/%s", verifiedNode, ns, smName)
		}

		recordedIDs := parseCommaSeparatedSnapshotIDs(recordedRaw)
		recordedSet := make(map[string]bool, len(recordedIDs))
		for _, rID := range recordedIDs {
			recordedSet[rID] = true
		}

		knownSet := make(map[string]bool, 16)
		var activePodExtra []string
		if authorizedByActiveLivePod && livePodSnapID != "" {
			activePodExtra = []string{livePodSnapID}
		}
		for _, id := range collectHibernautSnapshotIDs(sm, activePodExtra...) {
			knownSet[id] = true
		}
		for _, id := range authState.KnownIDs {
			knownSet[id] = true
		}
		if persistedNodeValid {
			for _, id := range persistedNodeEntry.SnapshotIDs {
				knownSet[id] = true
			}
		}
		for id := range recordedSet {
			knownSet[id] = true
		}

		fencedCaller := (curCurrent != verifiedNode && curTarget != verifiedNode) ||
			(curCurrent != "" && curCurrent != verifiedNode) ||
			(curTarget != "" && curTarget != verifiedNode) ||
			curPhase == "Completed" ||
			curPhase == "Failed"
		var fencedAllowedSet map[string]bool
		if fencedCaller {
			fencedAllowedSet = make(map[string]bool, 8)
			if persistedNodeValid {
				for _, id := range persistedNodeEntry.SnapshotIDs {
					fencedAllowedSet[id] = true
				}
			}
			if authorizedByActiveLivePod && livePodSnapID != "" {
				fencedAllowedSet[livePodSnapID] = true
			}
		}

		for _, id := range cleanIDs {
			if id == curLastSnap || id == curPrevSnap || id == curInProgSnap || id == curRestoreTargetSnap || id == curActiveRestoreSnap {
				return false, newAgentActionDenial(agentActionDenySnapshotScope, "forbidden: snapshot %q is currently active on %s/%s", id, ns, smName)
			}
			if !knownSet[id] {
				return false, newAgentActionDenial(agentActionDenySnapshotScope, "forbidden: snapshot %q is not a known/evicted/expired snapshot of %s/%s", id, ns, smName)
			}
			if fencedCaller && !fencedAllowedSet[id] && !recordedSet[id] {
				return false, newAgentActionDenial(agentActionDenyFenced, "forbidden: fenced caller node %q is not authorized for snapshot %q on %s/%s (currentNode=%q targetNode=%q)", verifiedNode, id, ns, smName, curCurrent, curTarget)
			}
		}

		var newIDs []string
		for _, id := range cleanIDs {
			if !recordedSet[id] && !isSnapshotIDRecordedInGCMessage(curMsg, id) {
				newIDs = append(newIDs, id)
			}
		}
		if len(newIDs) == 0 {
			return true, nil
		}

		mergedRecorded := appendBoundedUniqueSnapshotIDs(recordedIDs, maxRecordedGCSnapshots, newIDs...)
		smMeta := sm.DeepCopy()
		metaAnns := smMeta.GetAnnotations()
		if metaAnns == nil {
			metaAnns = make(map[string]string, 1)
		}
		metaAnns[annRecordedGCSnapshots] = strings.Join(mergedRecorded, ",")
		smMeta.SetAnnotations(metaAnns)
		updatedMeta, mErr := dynClient.Resource(hibernautGVR).Namespace(ns).Update(ctx, smMeta, metav1.UpdateOptions{})
		if mErr == nil {
			reservedSM = updatedMeta
			if reservedSM == nil {
				reservedSM = smMeta
			}
			reservedIDs = newIDs
			break
		}
		if apierrors.IsNotFound(mErr) {
			return true, nil
		}
		if apierrors.IsConflict(mErr) {
			continue
		}
		return false, fmt.Errorf("reserve recorded GC snapshots on %s/%s: %w", ns, smName, mErr)
	}
	if len(reservedIDs) == 0 {
		return false, fmt.Errorf("conflict reserving recorded snapshot GC stats on %s/%s", ns, smName)
	}

	// Phase 2: Persist status counters for the atomically reserved snapshot IDs.
	var lastStatusErr error
	curSM := reservedSM
	for attempt := 0; attempt < 5; attempt++ {
		refetched := false
		if attempt > 0 || curSM == nil {
			fetched, gErr := dynClient.Resource(hibernautGVR).Namespace(ns).Get(ctx, smName, metav1.GetOptions{})
			if gErr != nil {
				if apierrors.IsNotFound(gErr) {
					return true, nil
				}
				lastStatusErr = gErr
				break
			}
			curSM = fetched
			refetched = true
		}
		var curRecordedSet map[string]bool
		if refetched {
			var curRecordedRaw string
			if curAnns := curSM.GetAnnotations(); curAnns != nil {
				curRecordedRaw = curAnns[annRecordedGCSnapshots]
			}
			curRecordedIDs := parseCommaSeparatedSnapshotIDs(curRecordedRaw)
			curRecordedSet = make(map[string]bool, len(curRecordedIDs))
			for _, rID := range curRecordedIDs {
				curRecordedSet[rID] = true
			}
		}
		curMsg, _, _ := unstructured.NestedString(curSM.Object, "status", "message")
		var statusIDs []string
		for _, id := range reservedIDs {
			if refetched && !curRecordedSet[id] {
				continue
			}
			if !isSnapshotIDRecordedInGCMessage(curMsg, id) {
				statusIDs = append(statusIDs, id)
			}
		}
		if len(statusIDs) == 0 {
			return false, nil
		}

		appliedBytes := int64(0)
		appliedObjects := 0
		if len(statusIDs) == len(cleanIDs) {
			appliedBytes = req.ReclaimedBytes
			appliedObjects = req.DeletedObjects
		}

		smCopy := curSM.DeepCopy()
		status, _, _ := unstructured.NestedMap(smCopy.Object, "status")
		if status == nil {
			status = make(map[string]interface{})
		}
		prevDeleted, _, _ := unstructured.NestedInt64(smCopy.Object, "status", "gcDeletedSnapshots")
		prevBytes, _, _ := unstructured.NestedInt64(smCopy.Object, "status", "gcReclaimedBytes")
		status["gcDeletedSnapshots"] = clampAddInt64(prevDeleted, int64(len(statusIDs)))
		status["gcReclaimedBytes"] = clampAddInt64(prevBytes, appliedBytes)
		note := fmt.Sprintf("[GC: deleted %d snapshot(s) %s (%d objects, %.1f MiB)]",
			len(statusIDs), strings.Join(statusIDs, ","), appliedObjects, float64(appliedBytes)/(1024*1024))
		status["message"] = appendBoundedHibernautStatusMessage(curMsg, note, maxHibernautStatusMsgLen)
		_ = unstructured.SetNestedMap(smCopy.Object, status, "status")
		if _, uErr := dynClient.Resource(hibernautGVR).Namespace(ns).UpdateStatus(ctx, smCopy, metav1.UpdateOptions{}); uErr == nil {
			return false, nil
		} else if apierrors.IsNotFound(uErr) {
			return true, nil
		} else if apierrors.IsConflict(uErr) {
			lastStatusErr = uErr
			continue
		} else {
			lastStatusErr = uErr
			break
		}
	}
	c.unreserveRecordedGCSnapshotIDsBestEffort(ctx, dynClient, ns, smName, reservedIDs)
	if lastStatusErr != nil {
		return false, fmt.Errorf("record snapshot GC stats on %s/%s: %w", ns, smName, lastStatusErr)
	}
	return false, fmt.Errorf("conflict recording snapshot GC stats on %s/%s", ns, smName)
}
