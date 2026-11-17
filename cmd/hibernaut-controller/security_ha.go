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
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	authenticationv1 "k8s.io/api/authentication/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/leaderelection"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
	"k8s.io/client-go/util/retry"
	"k8s.io/utils/ptr"

	"github.com/GoogleCloudPlatform/gke-hibernaut/pkg/events"
	"github.com/GoogleCloudPlatform/gke-hibernaut/pkg/gcsstore"
	"github.com/GoogleCloudPlatform/gke-hibernaut/pkg/internalauth"
	"github.com/GoogleCloudPlatform/gke-hibernaut/pkg/workload"
)

const (
	defaultHibernautInitImage  = "gke-hibernaut:v0.1.0"
	leaderElectionLeaseName    = "hibernaut-controller-leader"
	restoreSlotsConfigMapName  = "hibernaut-restore-slots"
	restoreSlotWaiterStaleTTL  = 15 * time.Second
	tlsRotateBeforeExpiry      = 30 * 24 * time.Hour
	defaultOrphanSweepGrace    = 30 * time.Minute
	workloadStateHeartbeat     = 30 * time.Minute
	annIndependentTasks        = "hibernaut.gke.io/independent-tasks"
	tokenReviewCacheTTL        = 30 * time.Second
	maxTokenReviewCacheEntries = 2048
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
		c.informersMu.RUnlock()
		if lister != nil && synced != nil && synced() {
			if items, err := lister.Pods(ns).List(labels.Everything()); err == nil {
				for _, p := range items {
					if p != nil && p.Annotations != nil && strings.TrimSpace(p.Annotations[internalauth.AnnPrestopNonce]) == nonce {
						return true
					}
				}
				return false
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
					c.disabledStockoutHoldCleaned.Store(false)
					idCopy := identity
					c.currentLeaderID.Store(&idCopy)
					c.log.Info("Acquired controller leader lease", "identity", identity, "lease", leaderElectionLeaseName)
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
					c.reconcileLoop(leadCtx, activeCA)
				},
				OnStoppedLeading: func() {
					c.isLeader.Store(false)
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
		target, ok := workload.ResolvePodTarget(p)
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
		c.log.Info("Rejected unauthorized /internal/agent-action request",
			"action", req.Action, "requestedNode", req.NodeName, "reason", authErr.Error())
		writeAgentActionJSON(w, http.StatusForbidden, internalauth.AgentActionResponse{Error: authErr.Error()})
		return
	}

	ctx := r.Context()
	switch req.Action {
	case internalauth.ActionCordonNode:
		if err := c.cordonNodeScoped(ctx, verifiedNode, req.Preempting); err != nil {
			writeAgentActionJSON(w, http.StatusInternalServerError, internalauth.AgentActionResponse{Error: err.Error()})
			return
		}
		writeAgentActionJSON(w, http.StatusOK, internalauth.AgentActionResponse{OK: true})

	case internalauth.ActionUncordonNode:
		if err := c.uncordonNodeScoped(ctx, verifiedNode); err != nil {
			writeAgentActionJSON(w, http.StatusInternalServerError, internalauth.AgentActionResponse{Error: err.Error()})
			return
		}
		writeAgentActionJSON(w, http.StatusOK, internalauth.AgentActionResponse{OK: true})

	case internalauth.ActionDisownPod, internalauth.ActionDisownAndDeletePod:
		skipped, err := c.disownPodScoped(ctx, verifiedNode, req.PodNamespace, req.PodName, req.ExpectedPodUID, req.Action == internalauth.ActionDisownAndDeletePod)
		if err != nil {
			code := http.StatusInternalServerError
			if strings.Contains(err.Error(), "forbidden") {
				code = http.StatusForbidden
			}
			writeAgentActionJSON(w, code, internalauth.AgentActionResponse{Error: err.Error()})
			return
		}
		writeAgentActionJSON(w, http.StatusOK, internalauth.AgentActionResponse{OK: true, Skipped: skipped})

	case internalauth.ActionDeleteFixedIdentityPod:
		skipped, err := c.deleteFixedIdentityPodScoped(ctx, verifiedNode, req.PodNamespace, req.PodName, req.ExpectedPodUID)
		if err != nil {
			code := http.StatusInternalServerError
			if strings.Contains(err.Error(), "forbidden") {
				code = http.StatusForbidden
			}
			writeAgentActionJSON(w, code, internalauth.AgentActionResponse{Error: err.Error()})
			return
		}
		writeAgentActionJSON(w, http.StatusOK, internalauth.AgentActionResponse{OK: true, Skipped: skipped})

	case internalauth.ActionMarkPodRestoreDone, internalauth.ActionMarkPodColdRestarted:
		setAnns := map[string]string{}
		var delKeys []string
		if req.Action == internalauth.ActionMarkPodRestoreDone {
			snap := strings.TrimSpace(req.SnapshotID)
			if snap != "" && !gcsstore.IsValidSnapshotID(snap) {
				writeAgentActionJSON(w, http.StatusBadRequest, internalauth.AgentActionResponse{Error: fmt.Sprintf("invalid snapshotID %q", snap)})
				return
			}
			setAnns["hibernaut.gke.io/restored"] = "true"
			setAnns[workload.AnnotationRestoredAt] = c.now().UTC().Format(time.RFC3339Nano)
			if snap != "" {
				setAnns[annRestoreFrom] = snap
			}
		} else {
			delKeys = []string{annRestoreFrom}
			setAnns["hibernaut.gke.io/cold-restarted"] = "true"
			setAnns["hibernaut.gke.io/cold-restart-reason"] = cmp.Or(strings.TrimSpace(req.Reason), strings.TrimSpace(req.SnapshotID), "step-0")
		}
		skipped, err := c.patchPodAnnotationsScoped(ctx, verifiedNode, req.PodNamespace, req.PodName, req.ExpectedPodUID, setAnns, delKeys)
		if err != nil {
			code := http.StatusInternalServerError
			if strings.Contains(err.Error(), "forbidden") {
				code = http.StatusForbidden
			}
			writeAgentActionJSON(w, code, internalauth.AgentActionResponse{Error: err.Error()})
			return
		}
		writeAgentActionJSON(w, http.StatusOK, internalauth.AgentActionResponse{OK: true, Skipped: skipped})

	case internalauth.ActionClearHibernautAnnotations:
		if err := c.clearHibernautTriggerAnnotationsScoped(ctx, verifiedNode, req.PodNamespace, req.HibernautName, req.AnnotationKeys); err != nil {
			code := http.StatusInternalServerError
			if strings.Contains(err.Error(), "forbidden") {
				code = http.StatusForbidden
			}
			writeAgentActionJSON(w, code, internalauth.AgentActionResponse{Error: err.Error()})
			return
		}
		writeAgentActionJSON(w, http.StatusOK, internalauth.AgentActionResponse{OK: true})

	case internalauth.ActionClaimRestoreTarget:
		skipped, err := c.claimRestoreTargetScoped(ctx, verifiedNode, req.PodNamespace, req.PodName, req.ExpectedPodUID, req.HibernautName)
		if err != nil {
			code := http.StatusInternalServerError
			if strings.Contains(err.Error(), "forbidden") {
				code = http.StatusForbidden
			}
			writeAgentActionJSON(w, code, internalauth.AgentActionResponse{Error: err.Error()})
			return
		}
		writeAgentActionJSON(w, http.StatusOK, internalauth.AgentActionResponse{OK: true, Skipped: skipped})

	case internalauth.ActionCheckPoolKernelDriverCompat:
		allMismatch, err := c.checkPoolKernelDriverCompatScoped(ctx, verifiedNode, req)
		if err != nil {
			code := http.StatusInternalServerError
			if strings.Contains(err.Error(), "forbidden") {
				code = http.StatusForbidden
			}
			writeAgentActionJSON(w, code, internalauth.AgentActionResponse{Error: err.Error()})
			return
		}
		writeAgentActionJSON(w, http.StatusOK, internalauth.AgentActionResponse{OK: true, AllNodesMismatch: allMismatch})

	case internalauth.ActionReportNodeGPUDriver:
		if err := c.reportNodeGPUDriverScoped(ctx, verifiedNode, req.CallerNodeDriver); err != nil {
			code := http.StatusInternalServerError
			if strings.Contains(err.Error(), "invalid") {
				code = http.StatusBadRequest
			} else if strings.Contains(err.Error(), "forbidden") {
				code = http.StatusForbidden
			}
			writeAgentActionJSON(w, code, internalauth.AgentActionResponse{Error: err.Error()})
			return
		}
		writeAgentActionJSON(w, http.StatusOK, internalauth.AgentActionResponse{OK: true})

	case workload.ActionAcquireRestoreSlot, "AcquireRestoreSlot":
		if c.leaderElectionEnabled.Load() && !c.isLeader.Load() && r.Header.Get("X-Hibernaut-Leader-Forwarded") == "" {
			if fwdResp, fwdCode, ok := c.forwardRestoreSlotToLeader(ctx, bearer, body); ok {
				writeAgentActionJSON(w, fwdCode, fwdResp)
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
		resp := c.acquireRestoreSlotScoped(ctx, verifiedNode, slotReq)
		if !resp.OK && resp.Error != "" {
			code := http.StatusBadRequest
			if strings.Contains(resp.Error, "forbidden") {
				code = http.StatusForbidden
			}
			writeAgentActionJSON(w, code, resp)
			return
		}
		writeAgentActionJSON(w, http.StatusOK, resp)

	case workload.ActionReleaseRestoreSlot, "ReleaseRestoreSlot":
		if c.leaderElectionEnabled.Load() && !c.isLeader.Load() && r.Header.Get("X-Hibernaut-Leader-Forwarded") == "" {
			if fwdResp, fwdCode, ok := c.forwardRestoreSlotToLeader(ctx, bearer, body); ok {
				writeAgentActionJSON(w, fwdCode, fwdResp)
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
			if strings.Contains(err.Error(), "forbidden") || strings.Contains(err.Error(), "invalid") {
				code = http.StatusForbidden
			}
			writeAgentActionJSON(w, code, internalauth.AgentActionResponse{Error: err.Error()})
			return
		}
		writeAgentActionJSON(w, http.StatusOK, internalauth.AgentActionResponse{
			OK:        true,
			Token:     tok,
			ExpiresIn: int(expSec),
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
		return "", 0, fmt.Errorf("forbidden: invalid Workload Identity audience %q from node %q", aud, verifiedNode)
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

func (c *Controller) forwardRestoreSlotToLeader(ctx context.Context, bearer string, rawBody []byte) (workload.RestoreSlotResponse, int, bool) {
	if c == nil {
		return workload.RestoreSlotResponse{}, 0, false
	}
	leaderPodName := strings.TrimSpace(ptr.Deref(c.currentLeaderID.Load(), ""))
	if leaderPodName == "" {
		return workload.RestoreSlotResponse{}, 0, false
	}
	ns := cmp.Or(strings.TrimSpace(c.podNamespace), "hibernaut-system")
	leaderIP := c.resolveLeaderEndpointCached(ctx, ns, leaderPodName)
	if leaderIP == "" {
		return workload.RestoreSlotResponse{}, 0, false
	}
	caPEM := c.currentCABundle()
	if len(caPEM) == 0 {
		return workload.RestoreSlotResponse{}, 0, false
	}
	svcName := cmp.Or(strings.TrimSpace(c.webhookSvcName), "hibernaut-controller")
	tr := c.sharedLeaderForwardTransport(caPEM, fmt.Sprintf("%s.%s.svc", svcName, ns))
	if tr == nil {
		return workload.RestoreSlotResponse{}, 0, false
	}
	fwdCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	targetURL := fmt.Sprintf("https://%s:8443%s", leaderIP, internalauth.AgentActionPath)
	httpReq, err := http.NewRequestWithContext(fwdCtx, http.MethodPost, targetURL, bytes.NewReader(rawBody))
	if err != nil {
		return workload.RestoreSlotResponse{}, 0, false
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
		return workload.RestoreSlotResponse{}, 0, false
	}
	defer httpResp.Body.Close()
	if httpResp.StatusCode != http.StatusOK && httpResp.StatusCode != http.StatusForbidden && httpResp.StatusCode != http.StatusBadRequest {
		return workload.RestoreSlotResponse{}, 0, false
	}
	var out workload.RestoreSlotResponse
	if err := json.NewDecoder(io.LimitReader(httpResp.Body, 16<<10)).Decode(&out); err != nil {
		return workload.RestoreSlotResponse{}, 0, false
	}
	return out, httpResp.StatusCode, true
}

func (c *Controller) resolveRequestedRestoreGbps(ctx context.Context, verifiedNode string, req workload.RestoreSlotRequest) float64 {
	gpuCount := req.GPUCount
	hasLivePod := false
	podNS := strings.TrimSpace(req.PodNamespace)
	podName := strings.TrimSpace(req.PodName)
	if c != nil && podNS != "" && podName != "" {
		livePod := c.getCachedPod(podNS, podName)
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
	// Verified 0-GPU live pods do not pull multi-GiB GPU VRAM carriers and must
	// not consume GPU restore egress budget slots.
	if hasLivePod && gpuCount == 0 {
		return 0
	}
	if gpuCount > 0 && gpuCount < 8 {
		return defaultSmallPodRestoreGbps
	}
	return c.effectiveEstimatedNodeRestoreGbps()
}

func sweepRestoreSlotState(state *persistedRestoreSlotState, now time.Time) float64 {
	if state.Leases == nil {
		state.Leases = make(map[string]restoreSlotLease)
	}
	var used float64
	for k, lease := range state.Leases {
		if !now.Before(lease.ExpiresAt) {
			delete(state.Leases, k)
			continue
		}
		used += lease.Gbps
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

func upsertRestoreSlotWaiter(waiters []restoreSlotWaiter, entry restoreSlotWaiter) []restoreSlotWaiter {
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
			return waiters
		}
	}
	return append(waiters, entry)
}

func (c *Controller) mutateRestoreSlotState(ctx context.Context, fn func(*persistedRestoreSlotState) workload.RestoreSlotResponse) workload.RestoreSlotResponse {
	c.restoreSlotMu.Lock()
	defer c.restoreSlotMu.Unlock()

	applyLocal := func() workload.RestoreSlotResponse {
		st := persistedRestoreSlotState{
			Leases:  c.restoreSlotLeases,
			Waiters: slices.Clone(c.restoreSlotWaiters),
		}
		if st.Leases == nil {
			st.Leases = make(map[string]restoreSlotLease)
		}
		resp := fn(&st)
		c.restoreSlotLeases = st.Leases
		c.restoreSlotWaiters = st.Waiters
		return resp
	}

	failClosedStandby := func() workload.RestoreSlotResponse {
		return workload.RestoreSlotResponse{
			AgentActionResponse: internalauth.AgentActionResponse{OK: true},
			Granted:             false,
			RetryAfterMs:        1000,
			WaveActive:          true,
			BudgetGbps:          c.effectiveRegionalBudgetGbps(),
		}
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
			resp := fn(&st)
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
				return resp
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
		resp := fn(&st)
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
			return resp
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
	if pod.DeletionTimestamp != nil || pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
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
	podName := strings.TrimSpace(req.PodName)
	if podName == "" {
		return nil
	}
	podNS := strings.TrimSpace(req.PodNamespace)
	if podNS == "" {
		return fmt.Errorf("forbidden: podNamespace is required when podName %q is set", podName)
	}
	if c.isProtectedNamespace(podNS) {
		return fmt.Errorf("forbidden namespace %q", podNS)
	}
	livePod := c.getCachedPod(podNS, podName)
	if livePod == nil {
		kubeClient := c.webhookKubeClient()
		if kubeClient == nil {
			return nil
		}
		p, err := kubeClient.CoreV1().Pods(podNS).Get(ctx, podName, metav1.GetOptions{})
		if err != nil {
			if apierrors.IsNotFound(err) {
				return fmt.Errorf("forbidden: pod %s/%s not found", podNS, podName)
			}
			return err
		}
		livePod = p
	}
	if strings.TrimSpace(livePod.Spec.NodeName) != verifiedNode {
		return fmt.Errorf("forbidden: pod %s/%s is scheduled on %q, not caller node %q", podNS, podName, livePod.Spec.NodeName, verifiedNode)
	}
	expUID := cmp.Or(strings.TrimSpace(req.PodUID), strings.TrimSpace(req.ExpectedPodUID))
	if expUID != "" && string(livePod.UID) != expUID {
		return fmt.Errorf("forbidden: pod %s/%s UID %q does not match expected %q", podNS, podName, livePod.UID, expUID)
	}
	return nil
}

func (c *Controller) acquireRestoreSlotScoped(ctx context.Context, verifiedNode string, req workload.RestoreSlotRequest) workload.RestoreSlotResponse {
	if vErr := c.verifyAcquireRestoreSlotPod(ctx, verifiedNode, req); vErr != nil {
		return workload.RestoreSlotResponse{
			AgentActionResponse: internalauth.AgentActionResponse{Error: vErr.Error()},
			Granted:             false,
		}
	}
	now := c.now()
	ttl := c.effectiveRestoreSlotLeaseTTL()
	budget := c.effectiveRegionalBudgetGbps()
	reqGbps := c.resolveRequestedRestoreGbps(ctx, verifiedNode, req)
	key := restoreSlotKey(verifiedNode, req)
	snapID := strings.TrimSpace(req.SnapshotID)
	podNS := strings.TrimSpace(req.PodNamespace)
	podName := strings.TrimSpace(req.PodName)
	podUID := cmp.Or(strings.TrimSpace(req.PodUID), strings.TrimSpace(req.ExpectedPodUID))

	return c.mutateRestoreSlotState(ctx, func(st *persistedRestoreSlotState) workload.RestoreSlotResponse {
		used := sweepRestoreSlotState(st, now)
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

		// Work-conserving FIFO priority with 15s anti-starvation reservation:
		// reserve headroom for earlier active waiters that fit within the regional budget
		// while allowing smaller pods into slack for up to 15s; once the oldest waiter has
		// waited >= 15s, unconditionally reserve its full bandwidth so continuous streams
		// of small pods cannot starve an 8-GPU restore indefinitely.
		var reservedAhead float64
		for idx, w := range st.Waiters {
			if w.Key == key {
				break
			}
			oldestStarving := idx == 0 && !w.EnqueuedAt.IsZero() && now.Sub(w.EnqueuedAt) >= 15*time.Second
			if oldestStarving || (len(st.Leases) == 0 && reservedAhead == 0 && w.Gbps > budget) || used+reservedAhead+w.Gbps <= budget {
				reservedAhead += w.Gbps
			}
		}

		if (len(st.Leases) > 0 || reservedAhead > 0) && used+reservedAhead+reqGbps > budget {
			st.Waiters = upsertRestoreSlotWaiter(st.Waiters, restoreSlotWaiter{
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
				"usedGbps", used,
				"reservedAheadGbps", reservedAhead,
				"budgetGbps", budget,
				"queueDepth", len(st.Waiters),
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
		newUsed := used + reqGbps
		waveActive := len(st.Leases) > 1 || len(st.Waiters) > 0
		c.log.Info("Granted regional restore bandwidth slot",
			"node", verifiedNode,
			"pod", req.PodName,
			"snapshotID", req.SnapshotID,
			"grantedGbps", reqGbps,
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
		used := sweepRestoreSlotState(st, now)
		return workload.RestoreSlotResponse{
			AgentActionResponse: internalauth.AgentActionResponse{OK: true},
			Granted:             false,
			WaveActive:          len(st.Leases) > 1 || len(st.Waiters) > 0,
			UsedGbps:            used,
			BudgetGbps:          budget,
		}
	})
}

func (c *Controller) cordonPreemptedNode(ctx context.Context, nodeName string) error {
	nodeName = strings.TrimSpace(nodeName)
	if nodeName == "" || c.clientset == nil {
		return nil
	}
	return c.cordonNodeScoped(ctx, nodeName, true)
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
		return false, fmt.Errorf("forbidden: missing expectedPodUID")
	}
	if c.isProtectedNamespace(ns) {
		return false, fmt.Errorf("forbidden namespace %q", ns)
	}
	kubeClient := c.webhookKubeClient()
	dynClient := c.webhookDynamicClient()
	if kubeClient == nil || dynClient == nil {
		return false, fmt.Errorf("kubernetes client unavailable")
	}
	livePod, err := kubeClient.CoreV1().Pods(ns).Get(ctx, podName, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return false, fmt.Errorf("forbidden: pod %s/%s not found", ns, podName)
		}
		return false, err
	}
	if string(livePod.UID) != expectedUID {
		return false, fmt.Errorf("forbidden: pod %s/%s UID %q does not match expectedPodUID %q", ns, podName, livePod.UID, expectedUID)
	}
	if livePod.Annotations[workload.AnnotationDisownedOnPreemption] == "true" ||
		livePod.Status.Phase == corev1.PodSucceeded ||
		livePod.Status.Phase == corev1.PodFailed {
		return false, fmt.Errorf("forbidden: pod %s/%s is disowned or terminal", ns, podName)
	}
	if strings.TrimSpace(livePod.Spec.NodeName) != verifiedNode {
		return false, fmt.Errorf("forbidden: pod %s/%s is scheduled on %q, not caller node %q", ns, podName, livePod.Spec.NodeName, verifiedNode)
	}
	if !isHibernautManagedPod(livePod) {
		return false, fmt.Errorf("forbidden: pod %s/%s is not managed by Hibernaut", ns, podName)
	}
	target, hasTarget := workload.ResolvePodTarget(livePod)
	if smName == "" {
		smName = strings.TrimSpace(livePod.Annotations[workload.AnnotationMigrationName])
		if smName == "" && hasTarget {
			smName = target.HibernautName
		}
	}
	if smName == "" || !podMatchesMigration(livePod, smName) {
		return false, fmt.Errorf("forbidden: pod %s/%s does not match Hibernaut %q", ns, podName, smName)
	}
	if hasTarget {
		var existingSM *unstructured.Unstructured
		if fetched, fErr := dynClient.Resource(hibernautGVR).Namespace(ns).Get(ctx, smName, metav1.GetOptions{}); fErr == nil {
			existingSM = fetched
		}
		if _, spoofReason, vErr := c.verifyIncomingPodOwnerChain(ctx, target, livePod, existingSM); vErr != nil {
			return false, vErr
		} else if spoofReason != "" {
			return false, fmt.Errorf("forbidden: %s", spoofReason)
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
			p.Annotations[workload.AnnotationDisownedOnPreemption] == "true" ||
			p.Status.Phase == corev1.PodSucceeded ||
			p.Status.Phase == corev1.PodFailed {
			continue
		}
		pNode := strings.TrimSpace(p.Spec.NodeName)
		if pNode == "" || !podMatchesMigration(p, smName) {
			continue
		}
		// Claimant must be the newest live non-terminating matching pod; if livePod itself is
		// already terminating (e.g. a Hop 1 preemption within 2s of pod start), any non-terminating
		// replacement pod supersedes it immediately.
		if livePod.DeletionTimestamp != nil || p.CreationTimestamp.After(livePod.CreationTimestamp.Time) {
			return false, fmt.Errorf("forbidden: pod %s/%s is superseded by newer live pod %s on %q", ns, podName, p.Name, pNode)
		}
		if c.isNodeReachableForRunningPod(ctx, pNode, 20*time.Second) {
			hasOtherReachableLivePod = true
		}
	}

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
		curPhase = strings.TrimSpace(curPhase)
		curInProg = strings.TrimSpace(curInProg)
		curCurrent = strings.TrimSpace(curCurrent)
		curTarget = strings.TrimSpace(curTarget)
		activeParallelSnap := false
		if curPhase == "Snapshotting" && curInProg != "" {
			if dl, hasDL := effectiveCaptureWatchdogDeadline(sm, 155*time.Second); !hasDL || c.now().Before(dl) {
				activeParallelSnap = true
			}
		}
		if curTarget == verifiedNode && (activeParallelSnap || curCurrent == "" || curCurrent == verifiedNode) {
			return false, nil
		}
		holderless := (curCurrent == "" && curTarget == "") || isHolderlessMigrationPhase(curPhase)
		if !holderless && hasOtherReachableLivePod && curCurrent != verifiedNode && curTarget != verifiedNode {
			return false, fmt.Errorf("forbidden: Hibernaut %s/%s is actively held in phase %q (currentNode=%q targetNode=%q)", ns, smName, curPhase, curCurrent, curTarget)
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
			return false, nil
		} else if !apierrors.IsConflict(uErr) {
			return false, uErr
		}
	}
	return false, fmt.Errorf("conflict claiming restore targetNode on %s/%s", ns, smName)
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

func wakeParentBatchJobAfterDisown(ctx context.Context, kubeClient kubernetes.Interface, ns, jobName, podName string) {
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
		return
	}
	patchCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	_, _ = kubeClient.BatchV1().Jobs(ns).Patch(patchCtx, jobName, types.MergePatchType, patchBytes, metav1.PatchOptions{})
}

func (c *Controller) disownPodScoped(ctx context.Context, verifiedNode, ns, podName, expectedUID string, deleteAfter bool) (bool, error) {
	ns = strings.TrimSpace(ns)
	podName = strings.TrimSpace(podName)
	expectedUID = strings.TrimSpace(expectedUID)
	if ns == "" || podName == "" {
		return false, fmt.Errorf("missing pod namespace or name")
	}
	if expectedUID == "" {
		return false, fmt.Errorf("forbidden: missing expectedPodUID")
	}
	if c.isProtectedNamespace(ns) {
		return false, fmt.Errorf("forbidden namespace %q", ns)
	}
	kubeClient := c.webhookKubeClient()
	if kubeClient == nil {
		return false, fmt.Errorf("kubernetes client unavailable")
	}
	var (
		targetUID     types.UID
		parentJobName string
		wokeParentJob bool
		disownedOK    bool
	)
	for attempt := 0; attempt < 3; attempt++ {
		livePod, err := kubeClient.CoreV1().Pods(ns).Get(ctx, podName, metav1.GetOptions{})
		if err != nil {
			if apierrors.IsNotFound(err) {
				if parentJobName != "" && !wokeParentJob {
					wakeParentBatchJobAfterDisown(ctx, kubeClient, ns, parentJobName, podName)
				}
				return true, nil
			}
			return false, err
		}
		if strings.TrimSpace(livePod.Spec.NodeName) != verifiedNode {
			return false, fmt.Errorf("forbidden: pod %s/%s is scheduled on %q, not caller node %q", ns, podName, livePod.Spec.NodeName, verifiedNode)
		}
		if expectedUID != "" && string(livePod.UID) != expectedUID {
			return true, nil
		}
		if !isHibernautManagedPod(livePod) && livePod.Annotations[workload.AnnotationDisownedOnPreemption] != "true" {
			return false, fmt.Errorf("forbidden: pod %s/%s is not managed by Hibernaut", ns, podName)
		}
		if t, ok := workload.ResolvePodTarget(livePod); ok && t.FixedPodIdentity {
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

		// Phase 1: Strip OwnerReferences and controller-tracking labels
		// while preserving "batch.kubernetes.io/job-tracking" so kube-apiserver never deletes
		// an exited terminating Pod atomically inside Update without emitting MODIFIED.
		if livePod.Annotations == nil {
			livePod.Annotations = make(map[string]string)
		}
		annChanged := false
		if t, ok := workload.ResolvePodTarget(livePod); ok && t.HibernautName != "" {
			if livePod.Annotations[workload.AnnotationOriginalMigration] != t.HibernautName {
				livePod.Annotations[workload.AnnotationOriginalMigration] = t.HibernautName
				annChanged = true
			}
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
						wakeParentBatchJobAfterDisown(ctx, kubeClient, ns, parentJobName, podName)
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
			wakeParentBatchJobAfterDisown(ctx, kubeClient, ns, parentJobName, podName)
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
			c.log.Info("Disowned preempted Pod via node-scoped controller proxy",
				"pod", podName, "namespace", ns, "node", verifiedNode, "deleteAfter", deleteAfter)
		}
		break
	}
	if !disownedOK {
		return false, fmt.Errorf("conflict disowning pod %s/%s after 3 attempts; refusing to delete still-owned pod", ns, podName)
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
		return false, fmt.Errorf("forbidden: missing expectedPodUID")
	}
	if c.isProtectedNamespace(ns) {
		return false, fmt.Errorf("forbidden namespace %q", ns)
	}
	kubeClient := c.webhookKubeClient()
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
	if strings.TrimSpace(livePod.Spec.NodeName) != verifiedNode {
		return false, fmt.Errorf("forbidden: pod %s/%s is scheduled on %q, not caller node %q", ns, podName, livePod.Spec.NodeName, verifiedNode)
	}
	if expectedUID != "" && string(livePod.UID) != expectedUID {
		return true, nil
	}
	if !isHibernautManagedPod(livePod) {
		return false, fmt.Errorf("forbidden: pod %s/%s is not managed by Hibernaut", ns, podName)
	}
	target, ok := workload.ResolvePodTarget(livePod)
	if !ok || !target.FixedPodIdentity {
		return false, fmt.Errorf("forbidden: pod %s/%s is not a FixedPodIdentity workload", ns, podName)
	}
	targetUID := livePod.UID
	if c.isNodeCurrentlyReady(ctx, verifiedNode) {
		// When the host node is still Ready, request a short graceful deletion
		// (GracePeriodSeconds: 5) first so kubelet cleanly unmounts ReadWriteOnce CSI
		// volumes before falling back to GracePeriodSeconds: 0 if the Pod lingers.
		graceFive := int64(5)
		delErr := kubeClient.CoreV1().Pods(ns).Delete(ctx, podName, metav1.DeleteOptions{
			GracePeriodSeconds: &graceFive,
			Preconditions:      &metav1.Preconditions{UID: &targetUID},
		})
		if delErr != nil && !apierrors.IsNotFound(delErr) {
			return false, delErr
		}
		if apierrors.IsNotFound(delErr) {
			c.log.Info("Deleted FixedPodIdentity Pod post-commit via graceful node-scoped controller proxy",
				"pod", podName, "namespace", ns, "node", verifiedNode, "workloadKind", target.WorkloadKind, "workloadName", target.WorkloadName)
			return false, nil
		}
		waitBudget := c.effectiveFixedIdentityGracefulDeleteWait()
		deadline := time.Now().Add(waitBudget)
		gone := false
		for time.Now().Before(deadline) {
			curPod, gErr := kubeClient.CoreV1().Pods(ns).Get(ctx, podName, metav1.GetOptions{})
			if apierrors.IsNotFound(gErr) || (gErr == nil && curPod != nil && curPod.UID != targetUID) {
				gone = true
				break
			}
			select {
			case <-ctx.Done():
				break
			case <-time.After(50 * time.Millisecond):
			}
			if ctx.Err() != nil {
				break
			}
		}
		if gone {
			c.log.Info("Deleted FixedPodIdentity Pod post-commit cleanly within graceful 5s window",
				"pod", podName, "namespace", ns, "node", verifiedNode, "workloadKind", target.WorkloadKind, "workloadName", target.WorkloadName)
			return false, nil
		}
	}
	grace := int64(0)
	delErr := kubeClient.CoreV1().Pods(ns).Delete(ctx, podName, metav1.DeleteOptions{
		GracePeriodSeconds: &grace,
		Preconditions:      &metav1.Preconditions{UID: &targetUID},
	})
	if delErr != nil && !apierrors.IsNotFound(delErr) {
		return false, delErr
	}
	c.log.Info("Deleted FixedPodIdentity Pod post-commit without disownment via node-scoped controller proxy",
		"pod", podName, "namespace", ns, "node", verifiedNode, "workloadKind", target.WorkloadKind, "workloadName", target.WorkloadName)
	return false, nil
}

func (c *Controller) patchPodAnnotationsScoped(ctx context.Context, verifiedNode, ns, podName, expectedUID string, setAnns map[string]string, delKeys []string) (bool, error) {
	ns = strings.TrimSpace(ns)
	podName = strings.TrimSpace(podName)
	expectedUID = strings.TrimSpace(expectedUID)
	if ns == "" || podName == "" {
		return false, fmt.Errorf("missing pod namespace or name")
	}
	if expectedUID == "" {
		return false, fmt.Errorf("forbidden: missing expectedPodUID")
	}
	if c.isProtectedNamespace(ns) {
		return false, fmt.Errorf("forbidden namespace %q", ns)
	}
	kubeClient := c.webhookKubeClient()
	if kubeClient == nil {
		return false, fmt.Errorf("kubernetes client unavailable")
	}
	for attempt := 0; attempt < 3; attempt++ {
		livePod, err := kubeClient.CoreV1().Pods(ns).Get(ctx, podName, metav1.GetOptions{})
		if err != nil {
			if apierrors.IsNotFound(err) {
				return true, nil
			}
			return false, err
		}
		if strings.TrimSpace(livePod.Spec.NodeName) != verifiedNode {
			return false, fmt.Errorf("forbidden: pod %s/%s is scheduled on %q, not caller node %q", ns, podName, livePod.Spec.NodeName, verifiedNode)
		}
		if expectedUID != "" && string(livePod.UID) != expectedUID {
			return true, nil
		}
		if !isHibernautManagedPod(livePod) {
			return false, fmt.Errorf("forbidden: pod %s/%s is not managed by Hibernaut", ns, podName)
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
			if livePod.Annotations[k] != v {
				livePod.Annotations[k] = v
				changed = true
			}
		}
		if !changed {
			return false, nil
		}
		if _, uErr := kubeClient.CoreV1().Pods(ns).Update(ctx, livePod, metav1.UpdateOptions{}); uErr == nil {
			return false, nil
		} else if !apierrors.IsConflict(uErr) {
			return false, uErr
		}
	}
	return false, fmt.Errorf("conflict patching pod %s/%s annotations", ns, podName)
}

func (c *Controller) nodeOwnsLivePodForMigration(ctx context.Context, verifiedNode, ns, smName string) bool {
	if c == nil || verifiedNode == "" || ns == "" || smName == "" {
		return false
	}
	pods, err := c.listPodsForMigrationReadOnly(ctx, ns, smName)
	if err != nil {
		return false
	}
	for _, p := range pods {
		if p == nil || p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed {
			continue
		}
		if strings.TrimSpace(p.Spec.NodeName) == verifiedNode && podMatchesMigration(p, smName) {
			return true
		}
	}
	return false
}

func (c *Controller) clearHibernautTriggerAnnotationsScoped(ctx context.Context, verifiedNode, ns, smName string, keys []string) error {
	ns = strings.TrimSpace(ns)
	smName = strings.TrimSpace(smName)
	if ns == "" || smName == "" {
		return nil
	}
	if c.isProtectedNamespace(ns) {
		return fmt.Errorf("forbidden namespace %q", ns)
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
			return fmt.Errorf("forbidden annotation key %q", k)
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
		curNode, _, _ := unstructured.NestedString(sm.Object, "status", "currentNode")
		targetNode, _, _ := unstructured.NestedString(sm.Object, "status", "targetNode")
		curNode = strings.TrimSpace(curNode)
		targetNode = strings.TrimSpace(targetNode)
		nodeAuthorized := (curNode != "" && verifiedNode == curNode) ||
			(targetNode != "" && verifiedNode == targetNode) ||
			c.nodeOwnsLivePodForMigration(ctx, verifiedNode, ns, smName)
		if !nodeAuthorized {
			return fmt.Errorf("forbidden: Hibernaut %s/%s belongs to node %q (targetNode %q), not %q", ns, smName, curNode, targetNode, verifiedNode)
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
	anyEnabled := js.GetLabels()[labelEnabled] == "true"
	repJobs, _, _ := unstructured.NestedSlice(js.Object, "spec", "replicatedJobs")
	totalPods := int64(0)
	hasNonIndepRJ := false
	var multiReason string
	for _, rawRJ := range repJobs {
		rj, ok := rawRJ.(map[string]interface{})
		if !ok {
			continue
		}
		repName, _ := rj["name"].(string)
		repName = strings.TrimSpace(repName)
		podLabels, _, _ := unstructured.NestedStringMap(rj, "template", "spec", "template", "metadata", "labels")
		if podLabels[labelEnabled] == "true" {
			anyEnabled = true
		}
		rjAnns, _, _ := unstructured.NestedStringMap(rj, "template", "metadata", "annotations")
		podAnns, _, _ := unstructured.NestedStringMap(rj, "template", "spec", "template", "metadata", "annotations")
		rjIndep := topIndep ||
			rjAnns[annIndependentTasks] == "true" ||
			podAnns[annIndependentTasks] == "true" ||
			(podIndepOptIn && repName != "" && repName == strings.TrimSpace(podRJName))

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

		if rjIndep {
			if replicas > 0 && (parallelism > 1 || completions > 1) {
				if !strings.EqualFold(compMode, string(batchv1.IndexedCompletion)) {
					shownMode := cmp.Or(compMode, string(batchv1.NonIndexedCompletion))
					if multiReason == "" {
						multiReason = fmt.Sprintf("NonIndexed independent-tasks JobSet %s replicatedJob %q sets %s=true with parallelism=%d completions=%d and completionMode=%s; %s=true on multi-pod JobSet replicatedJobs requires template.spec.completionMode: Indexed",
							js.GetName(), repName, annIndependentTasks, parallelism, completions, shownMode, annIndependentTasks)
					}
					anyEnabled = true
				}
			}
			totalPods += replicas * parallelism
			continue
		}
		if replicas > 0 {
			hasNonIndepRJ = true
		}
		if (replicas > 1 || parallelism > 1) && multiReason == "" && replicas > 0 {
			multiReason = fmt.Sprintf("JobSet %s replicatedJob %q has replicas=%d parallelism=%d (>1 pod); Hibernaut v0.1.0 supports single-node workloads only", js.GetName(), repName, replicas, parallelism)
		}
		totalPods += replicas * parallelism
	}
	if !anyEnabled {
		return false, ""
	}
	if multiReason != "" {
		return true, multiReason
	}
	if hasNonIndepRJ && totalPods > 1 {
		return true, fmt.Sprintf("JobSet %s spans %d coordinated pods across replicatedJobs; Hibernaut v0.1.0 supports single-node workloads only", js.GetName(), totalPods)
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
			multiReason = fmt.Sprintf("PyTorchJob %s %s has replicas=%d (>1 pod); Hibernaut v0.1.0 supports single-node workloads only", ptj.GetName(), rType, replicas)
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
		return true, fmt.Sprintf("PyTorchJob %s has %d total distributed pods (Master+Worker); Hibernaut v0.1.0 supports single-node workloads only", ptj.GetName(), totalReplicas)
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
		return true, fmt.Sprintf("Job %s has parallelism=%d (>1 concurrent pod); Hibernaut v0.1.0 supports single-node workloads only (set %s=true with spec.completionMode: Indexed only for independent single-node array tasks)", job.Name, parallelism, annIndependentTasks)
	}
	return false, ""
}

func isMultiPodJob(job *batchv1.Job) (bool, string) {
	return isMultiPodJobWithPodOptIn(job, false)
}

func (c *Controller) detectMultiPodDistributedWorkload(ctx context.Context, pod *corev1.Pod, target workload.Target, hasTarget bool) (bool, string, events.ObjectRef) {
	if pod == nil {
		return false, "", events.ObjectRef{}
	}
	podIndep := pod.Annotations[annIndependentTasks] == "true"
	// Always enforce multi-node env checks (WORLD_SIZE / NNODES > 1 across pods)
	// and parent CR inspection even when pod.Annotations carries independent-tasks=true.
	if multiEnv, reason := podHasMultiNodeEnv(pod); multiEnv {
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
		js := c.getCachedJobSetReadOnly(target.Namespace, target.WorkloadName)
		if js == nil {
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
		ptj := c.getCachedPyTorchJobReadOnly(target.Namespace, target.WorkloadName)
		if ptj != nil && wantUID != "" && ptj.GetUID() != wantUID {
			ptj = nil
		}
		if ptj == nil {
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

func (c *Controller) effectiveFixedIdentityGracefulDeleteWait() time.Duration {
	if c != nil && c.fixedIdentityGracefulDeleteWait > 0 {
		return c.fixedIdentityGracefulDeleteWait
	}
	if c != nil && c.fixedIdentityGracefulDeleteWait < 0 {
		return 0
	}
	return 5 * time.Second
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
		return fmt.Errorf("forbidden: empty verified node")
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
		return false, fmt.Errorf("forbidden namespace %q", ns)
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
		return false, fmt.Errorf("forbidden: pod %s/%s is scheduled on %q, not caller node %q", ns, podName, livePod.Spec.NodeName, verifiedNode)
	}
	if req.ExpectedPodUID != "" && string(livePod.UID) != strings.TrimSpace(req.ExpectedPodUID) {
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
	)
	return allMismatch, nil
}
