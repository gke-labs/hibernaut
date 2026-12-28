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
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/xml"
	"errors"
	"fmt"
	"hash"
	"hash/crc32"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/klauspost/compress/zstd"

	"github.com/gke-labs/hibernaut/pkg/metrics"
)

const (
	StorageProviderGCS = "gcs"
	StorageProviderS3  = "s3"

	defaultS3Region         = "us-east-1"
	emptyPayloadSHA256      = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
	maxListXMLResponseBytes = 16 * 1024 * 1024
)

// S3Config configures pure-stdlib S3 / S3-compatible REST transport with AWS SigV4 signing.
type S3Config struct {
	Region            string
	Endpoint          string
	ForcePathStyle    bool
	AllowInsecureHTTP bool
	AccessKeyID       string
	SecretAccessKey   string
	SessionToken      string
}

func loadS3ConfigFromEnv() S3Config {
	region := strings.TrimSpace(os.Getenv("S3_REGION"))
	if region == "" {
		region = defaultS3Region
	}
	return S3Config{
		Region:            region,
		Endpoint:          strings.TrimRight(strings.TrimSpace(os.Getenv("S3_ENDPOINT")), "/"),
		ForcePathStyle:    parseBoolEnv("S3_FORCE_PATH_STYLE", false),
		AllowInsecureHTTP: parseBoolEnv("S3_ALLOW_INSECURE_HTTP", false),
		AccessKeyID:       strings.TrimSpace(os.Getenv("AWS_ACCESS_KEY_ID")),
		SecretAccessKey:   strings.TrimSpace(os.Getenv("AWS_SECRET_ACCESS_KEY")),
		SessionToken:      strings.TrimSpace(os.Getenv("AWS_SESSION_TOKEN")),
	}
}

func normalizeStorageProvider(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case StorageProviderS3:
		return StorageProviderS3
	default:
		return StorageProviderGCS
	}
}

// IsS3 reports whether this client is configured to use the S3 / S3-compatible backend.
func (c *Client) IsS3() bool {
	if c == nil {
		return false
	}
	return strings.EqualFold(strings.TrimSpace(c.Provider), StorageProviderS3)
}

// s3StorageLabel names the S3 backend in errors raised by S3 REST requests.
const s3StorageLabel = "S3"

// storageLabel returns the object storage service name ("S3" or "GCS") for errors.
func (c *Client) storageLabel() string {
	if c.IsS3() {
		return s3StorageLabel
	}
	return "GCS"
}

var (
	errPermanentStorageConfig = errors.New("permanent storage client configuration error")

	awsEC2MetadataIPv6  = net.ParseIP("fd00:ec2::254")
	thisNetworkIPv4CIDR = func() *net.IPNet {
		_, n, _ := net.ParseCIDR("0.0.0.0/8")
		return n
	}()
	linkLocalIPv4CIDR = func() *net.IPNet {
		_, n, _ := net.ParseCIDR("169.254.0.0/16")
		return n
	}()
	linkLocalIPv6CIDR = func() *net.IPNet {
		_, n, _ := net.ParseCIDR("fe80::/10")
		return n
	}()
)

type permanentStorageConfigError struct {
	err error
}

func (e *permanentStorageConfigError) Error() string { return e.err.Error() }

func (e *permanentStorageConfigError) Unwrap() error { return e.err }

func (e *permanentStorageConfigError) Is(target error) bool {
	return target == errPermanentStorageConfig
}

func newPermanentStorageConfigError(err error) error {
	if err == nil {
		return nil
	}
	return &permanentStorageConfigError{err: err}
}

// isBlockedDialIP reports whether a resolved IP address falls into a cloud metadata,
// link-local, unspecified (including RFC 1122 0.0.0.0/8), or multicast range that must
// never be dialed by object-storage HTTP transports (preventing DNS-rebinding and redirect SSRF).
func isBlockedDialIP(ip net.IP) (bool, string) {
	if ip == nil {
		return true, "empty IP address"
	}
	if ip4 := ip.To4(); ip4 != nil {
		ip = ip4
	}
	if linkLocalIPv4CIDR.Contains(ip) || linkLocalIPv6CIDR.Contains(ip) || ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() {
		return true, fmt.Sprintf("link-local metadata IP %q is blocked", ip.String())
	}
	if awsEC2MetadataIPv6 != nil && ip.Equal(awsEC2MetadataIPv6) {
		return true, fmt.Sprintf("cloud metadata IP %q is blocked", ip.String())
	}
	if ip.IsUnspecified() || thisNetworkIPv4CIDR.Contains(ip) || ip.IsMulticast() {
		return true, fmt.Sprintf("unspecified or multicast IP %q is blocked", ip.String())
	}
	return false, ""
}

func stripIPv6Zone(host string) string {
	if idx := strings.IndexByte(host, '%'); idx >= 0 {
		return host[:idx]
	}
	return host
}

func isLoopbackHost(host string) bool {
	h := strings.ToLower(strings.TrimSpace(strings.TrimSuffix(host, ".")))
	if h == "" {
		return false
	}
	if h == "localhost" || strings.HasSuffix(h, ".localhost") {
		return true
	}
	if ip := net.ParseIP(stripIPv6Zone(h)); ip != nil {
		if ip4 := ip.To4(); ip4 != nil {
			ip = ip4
		}
		return ip.IsLoopback()
	}
	return false
}

func isLoopbackEndpointURL(rawURL string) bool {
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil || u == nil {
		return false
	}
	return isLoopbackHost(u.Hostname())
}

// allowsLoopbackTransport reports whether this client's HTTP transport may dial or follow
// redirects to loopback addresses. Production clients (default endpoints or env-configured
// S3_ENDPOINT / GCS_ENDPOINT) never allow loopback; unit tests opt in via
// AllowLoopbackEndpointForTest (or direct non-env BaseURL=httptest.Server assignment on GCS).
func (c *Client) allowsLoopbackTransport() bool {
	if c == nil {
		return false
	}
	if c.AllowLoopbackEndpointForTest {
		return true
	}
	if !c.IsS3() && !c.endpointFromEnv {
		ep := strings.TrimSpace(c.BaseURL)
		if ep != "" && ep != defaultGCSBaseURL && isLoopbackEndpointURL(ep) {
			return true
		}
	}
	return false
}

func isBlockedMetadataOrLinkLocalHost(host string, allowLoopback bool) (bool, string) {
	h := strings.ToLower(strings.TrimSpace(strings.TrimSuffix(host, ".")))
	if h == "" {
		return true, "empty endpoint host"
	}
	switch h {
	case "metadata", "metadata.google.internal", "metadata.goog", "instance-data":
		return true, fmt.Sprintf("cloud metadata hostname %q is blocked", host)
	}
	if strings.HasSuffix(h, ".metadata.google.internal") {
		return true, fmt.Sprintf("cloud metadata hostname %q is blocked", host)
	}
	if (h == "localhost" || strings.HasSuffix(h, ".localhost")) && !allowLoopback {
		return true, fmt.Sprintf("loopback hostname %q is blocked in production", host)
	}
	if ip := net.ParseIP(stripIPv6Zone(h)); ip != nil {
		if blocked, reason := isBlockedDialIP(ip); blocked {
			return true, reason
		}
		if ip4 := ip.To4(); ip4 != nil {
			ip = ip4
		}
		if ip.IsLoopback() && !allowLoopback {
			return true, fmt.Sprintf("loopback IP %q is blocked in production", host)
		}
	}
	return false, ""
}

// ValidateStorageEndpointURL validates a configured S3_ENDPOINT or GCS_ENDPOINT URL against
// SSRF and insecure-transport rules. Link-local metadata addresses (169.254.0.0/16, fe80::/10,
// fd00:ec2::254, metadata.google.internal) and unspecified/multicast addresses are always
// rejected. Plain HTTP is rejected unless allowInsecureHTTP is true. Loopback addresses
// (127.0.0.1, ::1, localhost) are rejected unless allowLoopback is true.
func ValidateStorageEndpointURL(rawURL string, allowInsecureHTTP, allowLoopback bool) error {
	trimmed := strings.TrimSpace(rawURL)
	if trimmed == "" {
		return nil
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return newPermanentStorageConfigError(fmt.Errorf("invalid storage endpoint URL %q: %w", redactCredentialsText(trimmed), err))
	}
	scheme := strings.ToLower(strings.TrimSpace(u.Scheme))
	switch scheme {
	case "https":
	case "http":
		if !allowInsecureHTTP {
			return newPermanentStorageConfigError(fmt.Errorf("insecure http storage endpoint %q rejected (set S3_ALLOW_INSECURE_HTTP=true only for cluster-internal S3 services)", redactCredentialsText(trimmed)))
		}
	default:
		return newPermanentStorageConfigError(fmt.Errorf("unsupported storage endpoint scheme %q (expected https)", u.Scheme))
	}
	if u.User != nil {
		return newPermanentStorageConfigError(fmt.Errorf("storage endpoint URL must not embed credentials in userinfo"))
	}
	if u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || strings.Contains(trimmed, "#") {
		return newPermanentStorageConfigError(fmt.Errorf("storage endpoint URL must not include query parameters or fragments"))
	}
	host := strings.TrimSpace(u.Hostname())
	if host == "" {
		return newPermanentStorageConfigError(fmt.Errorf("storage endpoint URL missing host"))
	}
	if blocked, reason := isBlockedMetadataOrLinkLocalHost(host, allowLoopback); blocked {
		return newPermanentStorageConfigError(fmt.Errorf("storage endpoint SSRF protection: %s", reason))
	}
	return nil
}

// ValidateEndpoint checks the client's configured endpoint URL against SSRF and TLS rules.
func (c *Client) ValidateEndpoint() error {
	if c == nil {
		return newPermanentStorageConfigError(fmt.Errorf("nil gcsstore Client"))
	}
	if c.IsS3() {
		ep := strings.TrimSpace(c.S3.Endpoint)
		if ep == "" {
			if c.endpointErr != nil && !c.AllowLoopbackEndpointForTest {
				return c.endpointErr
			}
			return nil
		}
		return ValidateStorageEndpointURL(ep, c.S3.AllowInsecureHTTP, c.AllowLoopbackEndpointForTest)
	}
	if c.endpointErr != nil && !c.AllowLoopbackEndpointForTest {
		return c.endpointErr
	}
	ep := strings.TrimSpace(c.BaseURL)
	if ep == "" || ep == defaultGCSBaseURL {
		return nil
	}
	// Existing tests may assign httptest.NewServer URLs on loopback directly to BaseURL;
	// still block metadata / link-local / multicast addresses unconditionally.
	return ValidateStorageEndpointURL(ep, true, true)
}

var (
	redactAuthHeaderRe = regexp.MustCompile(`(?i)(Authorization:\s*(?:AWS4-HMAC-SHA256|Bearer)\s+)[^\r\n,;]+`)
	redactAmzCredRe    = regexp.MustCompile(`(?i)(X-Amz-Credential=|Credential=)[^&,\s"']+`)
	redactAmzSigRe     = regexp.MustCompile(`(?i)(X-Amz-Signature=|Signature=)[^&,\s"']+`)
	redactAmzTokRe     = regexp.MustCompile(`(?i)(X-Amz-Security-Token[:=]\s*)[^&,\s"'\r\n]+`)
)

func redactCredentialsText(raw string) string {
	if raw == "" {
		return raw
	}
	s := redactAuthHeaderRe.ReplaceAllString(raw, `${1}<redacted>`)
	s = redactAmzCredRe.ReplaceAllString(s, `${1}<redacted>`)
	s = redactAmzSigRe.ReplaceAllString(s, `${1}<redacted>`)
	s = redactAmzTokRe.ReplaceAllString(s, `${1}<redacted>`)
	return s
}

func (c *Client) redactClientText(raw string) string {
	if raw == "" {
		return raw
	}
	scrubbed := redactCredentialsText(raw)
	if c == nil {
		return scrubbed
	}
	secret := strings.TrimSpace(c.S3.SecretAccessKey)
	tok := strings.TrimSpace(c.S3.SessionToken)
	for _, sensitive := range []string{secret, tok} {
		if sensitive == "" {
			continue
		}
		if strings.Contains(scrubbed, sensitive) {
			scrubbed = strings.ReplaceAll(scrubbed, sensitive, "<redacted>")
		}
		if escaped := url.QueryEscape(sensitive); escaped != sensitive && strings.Contains(scrubbed, escaped) {
			scrubbed = strings.ReplaceAll(scrubbed, escaped, "<redacted>")
		}
		if uriEscaped := awsURIEncode(sensitive, true); uriEscaped != sensitive && strings.Contains(scrubbed, uriEscaped) {
			scrubbed = strings.ReplaceAll(scrubbed, uriEscaped, "<redacted>")
		}
	}
	return scrubbed
}

func (c *Client) redactClientError(err error) error {
	if err == nil {
		return nil
	}
	err = redactURLError(err)
	if c == nil {
		return err
	}
	msg := err.Error()
	scrubbed := c.redactClientText(msg)
	if scrubbed == msg {
		return err
	}
	return &redactedError{msg: scrubbed, cause: err}
}

type redactedError struct {
	msg   string
	cause error
}

func (e *redactedError) Error() string { return e.msg }

func (e *redactedError) Unwrap() error {
	// Unwrap only sentinel errors whose Error() strings do not re-expose secrets.
	switch {
	case errors.Is(e.cause, context.DeadlineExceeded):
		return context.DeadlineExceeded
	case errors.Is(e.cause, context.Canceled):
		return context.Canceled
	case errors.Is(e.cause, ErrPreconditionFailed):
		return ErrPreconditionFailed
	case errors.Is(e.cause, errPermanentStorageConfig):
		return errPermanentStorageConfig
	default:
		return nil
	}
}

func (c *Client) s3Region() string {
	if c != nil && strings.TrimSpace(c.S3.Region) != "" {
		return strings.TrimSpace(c.S3.Region)
	}
	return defaultS3Region
}

func (c *Client) s3EndpointBase() (string, error) {
	if err := c.ValidateEndpoint(); err != nil {
		return "", err
	}
	if c != nil && strings.TrimSpace(c.S3.Endpoint) != "" {
		return strings.TrimRight(strings.TrimSpace(c.S3.Endpoint), "/"), nil
	}
	return fmt.Sprintf("https://s3.%s.amazonaws.com", c.s3Region()), nil
}

// awsURIEncode implements RFC 3986 percent-encoding required by AWS Signature Version 4.
// Unreserved characters are A-Z, a-z, 0-9, '-', '_', '.', '~'. When encodeSlash is false,
// '/' is preserved verbatim for canonical URI object paths.
func awsURIEncode(s string, encodeSlash bool) string {
	var b strings.Builder
	b.Grow(len(s) + 8)
	const hexChars = "0123456789ABCDEF"
	for i := 0; i < len(s); i++ {
		ch := s[i]
		isUnreserved := (ch >= 'A' && ch <= 'Z') ||
			(ch >= 'a' && ch <= 'z') ||
			(ch >= '0' && ch <= '9') ||
			ch == '-' || ch == '_' || ch == '.' || ch == '~'
		if isUnreserved || (!encodeSlash && ch == '/') {
			b.WriteByte(ch)
		} else {
			b.WriteByte('%')
			b.WriteByte(hexChars[ch>>4])
			b.WriteByte(hexChars[ch&0x0F])
		}
	}
	return b.String()
}

func encodeObjectPathSegments(objectName string) string {
	trimmed := strings.TrimPrefix(objectName, "/")
	if trimmed == "" {
		return ""
	}
	parts := strings.Split(trimmed, "/")
	for i, p := range parts {
		parts[i] = awsURIEncode(p, true)
	}
	return strings.Join(parts, "/")
}

func (c *Client) useS3PathStyle(endpointURL *url.URL, bucket string) bool {
	if c != nil && c.S3.ForcePathStyle {
		return true
	}
	if endpointURL == nil {
		return true
	}
	host := endpointURL.Hostname()
	if net.ParseIP(stripIPv6Zone(host)) != nil {
		return true
	}
	if strings.Contains(bucket, ".") && strings.EqualFold(endpointURL.Scheme, "https") {
		return true
	}
	return false
}

// s3ObjectURL builds the request URL and canonical path for an S3 object (or bucket root when objectName == "").
func (c *Client) s3ObjectURL(bucket, objectName string, query url.Values) (string, error) {
	base, err := c.s3EndpointBase()
	if err != nil {
		return "", err
	}
	u, err := url.Parse(base)
	if err != nil {
		return "", newPermanentStorageConfigError(fmt.Errorf("parse S3 endpoint: %w", err))
	}
	bkt := strings.TrimSpace(bucket)
	if bkt == "" {
		return "", newPermanentStorageConfigError(fmt.Errorf("S3 bucket name is empty"))
	}
	if err := ValidateBucketName(bkt); err != nil {
		return "", newPermanentStorageConfigError(fmt.Errorf("invalid S3 bucket name %q: %w", bkt, err))
	}
	if len(bkt) > 63 {
		return "", newPermanentStorageConfigError(fmt.Errorf("invalid S3 bucket name %q: length %d exceeds 63 characters", bkt, len(bkt)))
	}
	basePath := awsURIEncode(strings.TrimRight(u.Path, "/"), false)
	objSegs := encodeObjectPathSegments(objectName)

	var escapedPath string
	if c.useS3PathStyle(u, bkt) {
		escapedPath = basePath + "/" + awsURIEncode(bkt, true)
		if objSegs != "" {
			escapedPath += "/" + objSegs
		}
	} else {
		if strings.Contains(bkt, "_") {
			return "", newPermanentStorageConfigError(fmt.Errorf("invalid S3 virtual-hosted bucket name %q: underscores are not valid in DNS labels", bkt))
		}
		u.Host = bkt + "." + u.Host
		if objSegs != "" {
			escapedPath = basePath + "/" + objSegs
		} else if basePath != "" {
			escapedPath = basePath + "/"
		} else {
			escapedPath = "/"
		}
	}
	if escapedPath == "" {
		escapedPath = "/"
	}
	rawURL := fmt.Sprintf("%s://%s%s", u.Scheme, u.Host, escapedPath)
	if len(query) > 0 {
		rawURL += "?" + canonicalQueryString(query)
	}
	return rawURL, nil
}

func canonicalQueryString(vals url.Values) string {
	if len(vals) == 0 {
		return ""
	}
	type kv struct {
		k string
		v string
	}
	var pairs []kv
	for k, vs := range vals {
		ek := awsURIEncode(k, true)
		if len(vs) == 0 {
			pairs = append(pairs, kv{k: ek, v: ""})
			continue
		}
		for _, v := range vs {
			pairs = append(pairs, kv{k: ek, v: awsURIEncode(v, true)})
		}
	}
	sort.Slice(pairs, func(i, j int) bool {
		if pairs[i].k != pairs[j].k {
			return pairs[i].k < pairs[j].k
		}
		return pairs[i].v < pairs[j].v
	})
	var b strings.Builder
	for i, p := range pairs {
		if i > 0 {
			b.WriteByte('&')
		}
		b.WriteString(p.k)
		b.WriteByte('=')
		b.WriteString(p.v)
	}
	return b.String()
}

func canonicalHostForSigV4(req *http.Request) string {
	host := strings.ToLower(strings.TrimSpace(req.Host))
	if host == "" && req.URL != nil {
		host = strings.ToLower(strings.TrimSpace(req.URL.Host))
	}
	scheme := ""
	if req.URL != nil {
		scheme = strings.ToLower(strings.TrimSpace(req.URL.Scheme))
	}
	if scheme == "https" && strings.HasSuffix(host, ":443") {
		host = strings.TrimSuffix(host, ":443")
	} else if scheme == "http" && strings.HasSuffix(host, ":80") {
		host = strings.TrimSuffix(host, ":80")
	}
	return host
}

func normalizeHeaderValue(vals []string) string {
	parts := make([]string, 0, len(vals))
	for _, v := range vals {
		fields := strings.Fields(strings.TrimSpace(v))
		parts = append(parts, strings.Join(fields, " "))
	}
	return strings.Join(parts, ",")
}

func hmacSHA256Bytes(key []byte, data string) []byte {
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write([]byte(data))
	return mac.Sum(nil)
}

func deriveS3SigningKey(secretKey, dateStamp, region string) []byte {
	kDate := hmacSHA256Bytes([]byte("AWS4"+secretKey), dateStamp)
	kRegion := hmacSHA256Bytes(kDate, region)
	kService := hmacSHA256Bytes(kRegion, "s3")
	return hmacSHA256Bytes(kService, "aws4_request")
}

// signS3RequestAt signs req using AWS Signature Version 4 at timestamp now.
// payloadSHA256 must be the lowercase hex SHA-256 of the request body (or emptyPayloadSHA256
// for empty bodies, or "UNSIGNED-PAYLOAD" only when streaming over TLS).
func signS3RequestAt(req *http.Request, cfg S3Config, payloadSHA256 string, now time.Time) error {
	if req == nil || req.URL == nil {
		return fmt.Errorf("nil S3 HTTP request")
	}
	ak := strings.TrimSpace(cfg.AccessKeyID)
	sk := strings.TrimSpace(cfg.SecretAccessKey)
	if ak == "" || sk == "" {
		return fmt.Errorf("missing S3 static credentials (AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY required)")
	}
	region := strings.TrimSpace(cfg.Region)
	if region == "" {
		region = defaultS3Region
	}
	if strings.TrimSpace(payloadSHA256) == "" {
		payloadSHA256 = emptyPayloadSHA256
	}
	utc := now.UTC()
	amzDate := utc.Format("20060102T150405Z")
	dateStamp := utc.Format("20060102")

	host := canonicalHostForSigV4(req)
	req.Host = host
	req.Header.Set("X-Amz-Date", amzDate)
	req.Header.Set("X-Amz-Content-Sha256", payloadSHA256)
	if tok := strings.TrimSpace(cfg.SessionToken); tok != "" {
		req.Header.Set("X-Amz-Security-Token", tok)
	}

	canonicalURI := awsURIEncode(req.URL.Path, false)
	if canonicalURI == "" {
		canonicalURI = "/"
	}
	canonicalQuery := canonicalQueryString(req.URL.Query())

	headerMap := map[string]string{
		"host":                 host,
		"x-amz-content-sha256": payloadSHA256,
		"x-amz-date":           amzDate,
	}
	for _, hName := range []string{
		"content-type",
		"if-match",
		"if-none-match",
		"range",
		"x-amz-checksum-crc32c",
		"x-amz-security-token",
	} {
		if vals := req.Header.Values(hName); len(vals) > 0 {
			v := normalizeHeaderValue(vals)
			if v != "" {
				headerMap[hName] = v
			}
		}
	}

	signedHeaderKeys := make([]string, 0, len(headerMap))
	for k := range headerMap {
		signedHeaderKeys = append(signedHeaderKeys, k)
	}
	slices.Sort(signedHeaderKeys)

	var canonHeaders strings.Builder
	for _, k := range signedHeaderKeys {
		canonHeaders.WriteString(k)
		canonHeaders.WriteByte(':')
		canonHeaders.WriteString(headerMap[k])
		canonHeaders.WriteByte('\n')
	}
	signedHeaders := strings.Join(signedHeaderKeys, ";")

	canonicalReq := strings.Join([]string{
		req.Method,
		canonicalURI,
		canonicalQuery,
		canonHeaders.String(),
		signedHeaders,
		payloadSHA256,
	}, "\n")

	canonReqSum := sha256.Sum256([]byte(canonicalReq))
	scope := fmt.Sprintf("%s/%s/s3/aws4_request", dateStamp, region)
	stringToSign := strings.Join([]string{
		"AWS4-HMAC-SHA256",
		amzDate,
		scope,
		hex.EncodeToString(canonReqSum[:]),
	}, "\n")

	signingKey := deriveS3SigningKey(sk, dateStamp, region)
	sigHex := hex.EncodeToString(hmacSHA256Bytes(signingKey, stringToSign))
	authHeader := fmt.Sprintf("AWS4-HMAC-SHA256 Credential=%s/%s, SignedHeaders=%s, Signature=%s",
		ak, scope, signedHeaders, sigHex)
	req.Header.Set("Authorization", authHeader)
	return nil
}

func (c *Client) signS3Request(req *http.Request, payloadSHA256 string) error {
	return signS3RequestAt(req, c.S3, payloadSHA256, time.Now().UTC())
}

// s3ListBucketResult parses standard S3 and GCS XML API ListObjectsV2 responses.
type s3ListBucketResult struct {
	XMLName               xml.Name             `xml:"ListBucketResult"`
	IsTruncated           bool                 `xml:"IsTruncated"`
	NextContinuationToken string               `xml:"NextContinuationToken"`
	Contents              []s3ListObjectItem   `xml:"Contents"`
	CommonPrefixes        []s3ListCommonPrefix `xml:"CommonPrefixes"`
}

type s3ListObjectItem struct {
	Key          string `xml:"Key"`
	Generation   string `xml:"Generation"`
	LastModified string `xml:"LastModified"`
	ETag         string `xml:"ETag"`
	Size         int64  `xml:"Size"`
}

type s3ListCommonPrefix struct {
	Prefix string `xml:"Prefix"`
}

func parseListObjectsV2XML(body []byte, useETagAsGeneration bool) (gcsListResponse, error) {
	var parsed s3ListBucketResult
	if err := xml.Unmarshal(body, &parsed); err != nil {
		return gcsListResponse{}, fmt.Errorf("decode ListObjectsV2 XML: %w", err)
	}
	out := gcsListResponse{
		Items:    make([]gcsListItem, 0, len(parsed.Contents)),
		Prefixes: make([]string, 0, len(parsed.CommonPrefixes)),
	}
	if parsed.IsTruncated {
		out.NextPageToken = strings.TrimSpace(parsed.NextContinuationToken)
	}
	for _, item := range parsed.Contents {
		gen := strings.TrimSpace(item.Generation)
		if useETagAsGeneration {
			gen = strings.TrimSpace(item.ETag)
		}
		out.Items = append(out.Items, gcsListItem{
			Name:        item.Key,
			Size:        strconv.FormatInt(item.Size, 10),
			Generation:  gen,
			TimeCreated: item.LastModified,
			Updated:     item.LastModified,
		})
	}
	for _, cp := range parsed.CommonPrefixes {
		if cp.Prefix != "" {
			out.Prefixes = append(out.Prefixes, cp.Prefix)
		}
	}
	return out, nil
}

func formatS3ETagForIfMatch(etag string) string {
	trimmed := strings.TrimSpace(etag)
	if trimmed == "" || trimmed == "*" {
		return trimmed
	}
	if strings.HasPrefix(trimmed, `"`) && strings.HasSuffix(trimmed, `"`) {
		return trimmed
	}
	return `"` + strings.Trim(trimmed, `"`) + `"`
}

func normalizeS3ETag(etag string) string {
	return strings.Trim(strings.TrimSpace(etag), `"`)
}

func parseS3ObjectMetadataHeaders(hdr http.Header, bucket, objectName string) (*ObjectMetadata, error) {
	meta := &ObjectMetadata{
		Name:       objectName,
		Bucket:     bucket,
		Generation: strings.TrimSpace(hdr.Get("ETag")),
	}
	if cl := strings.TrimSpace(hdr.Get("Content-Length")); cl != "" {
		sz, err := strconv.ParseInt(cl, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("invalid Content-Length %q in S3 HEAD metadata for %s: %w", cl, objectName, err)
		}
		meta.Size = sz
		meta.HasSize = true
	}
	if crcHdr := strings.TrimSpace(hdr.Get("X-Amz-Checksum-Crc32c")); crcHdr != "" {
		if crc, ok := decodeCRC32CBase64(crcHdr); ok {
			meta.CRC32C = crc
			meta.HasCRC32C = true
		}
	}
	if lm := strings.TrimSpace(hdr.Get("Last-Modified")); lm != "" {
		if ts, err := http.ParseTime(lm); err == nil {
			meta.TimeCreated = ts.UTC()
		}
	}
	return meta, nil
}

func (c *Client) uploadBytesS3Once(
	attemptCtx context.Context,
	verifyCtx context.Context,
	objectName string,
	data []byte,
	contentType string,
	localCRC uint32,
	mode uploadConditionMode,
	ifGenerationMatch string,
	allow412Fn func() bool,
) (uint32, error) {
	u, err := c.s3ObjectURL(c.Bucket, objectName, nil)
	if err != nil {
		return 0, c.redactClientError(err)
	}
	watchdog := newStallWatchdog(attemptCtx, c.effectiveUploadStallTimeout())
	defer watchdog.Stop()

	sum256 := sha256.Sum256(data)
	payloadHash := hex.EncodeToString(sum256[:])

	safeBody := &cancelSafeProgressReader{
		r:        bytes.NewReader(data),
		watchdog: watchdog,
	}
	defer safeBody.CloseAndFence()

	var bodyReader io.Reader = safeBody
	if len(data) == 0 {
		bodyReader = http.NoBody
	}
	req, err := http.NewRequestWithContext(watchdog.Context(), http.MethodPut, u, bodyReader)
	if err != nil {
		return 0, c.redactClientError(err)
	}
	req.ContentLength = int64(len(data))
	if contentType == "" {
		contentType = "application/octet-stream"
	}
	req.Header.Set("Content-Type", contentType)
	if ifGen := strings.TrimSpace(ifGenerationMatch); ifGen == "0" {
		req.Header.Set("If-None-Match", "*")
	} else if ifGen != "" {
		req.Header.Set("If-Match", formatS3ETagForIfMatch(ifGen))
	}
	if err := c.signS3Request(req, payloadHash); err != nil {
		return 0, c.redactClientError(err)
	}

	resp, err := c.pickHTTPClient().Do(req)
	if err != nil {
		err = c.redactClientError(watchdog.NormalizeError(err))
		metrics.Default().RecordGCSRequest("upload", metrics.StatusClassFromHTTP(0, err))
		return 0, err
	}
	watchdog.Touch()
	defer resp.Body.Close()

	respReader := &progressReader{r: resp.Body, watchdog: watchdog}
	body, readErr := io.ReadAll(io.LimitReader(respReader, maxGCSMetadataResponseBytes))
	_, _ = io.Copy(io.Discard, respReader)
	safeBody.CloseAndFence()
	if readErr != nil {
		readErr = c.redactClientError(watchdog.NormalizeError(readErr))
		metrics.Default().RecordGCSRequest("upload", metrics.StatusClassFromHTTP(0, readErr))
		return 0, readErr
	}
	metrics.Default().RecordGCSRequest("upload", metrics.StatusClassFromHTTP(resp.StatusCode, nil))

	if resp.StatusCode == http.StatusPreconditionFailed && mode == uploadModeImmutable {
		if allow412Fn != nil && !allow412Fn() {
			return 0, &immutableConflictError{
				ObjectName: objectName,
				Reason:     "unexpected pre-existing page-server chunk on unhedged initial upload attempt",
			}
		}
		if vErr := c.verifyExistingImmutableObjectOn412(verifyCtx, objectName, int64(len(data)), localCRC, payloadHash); vErr != nil {
			return 0, vErr
		}
		return localCRC, nil
	}

	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		if safeBody.BytesRead() != int64(len(data)) {
			return 0, fmt.Errorf("S3 upload verification failed: short request body read (%d/%d bytes) on %s", safeBody.BytesRead(), len(data), objectName)
		}
		if hdrCRC := strings.TrimSpace(resp.Header.Get("X-Amz-Checksum-Crc32c")); hdrCRC != "" {
			if remoteCRC, ok := decodeCRC32CBase64(hdrCRC); !ok || remoteCRC != localCRC {
				return 0, fmt.Errorf("S3 upload CRC32C mismatch on %s", objectName)
			}
		}
		return localCRC, nil
	}
	ra, hasRA := parseRetryAfterHeader(resp.Header.Get("Retry-After"))
	return 0, &gcsHTTPStatusError{
		Backend:    s3StorageLabel,
		Op:         "upload",
		ObjectName: objectName,
		StatusCode: resp.StatusCode,
		Body:       c.redactClientText(string(body)),
		RetryAfter: ra,
		HasRetry:   hasRA,
	}
}

func (c *Client) uploadMemSliceS3Once(
	attemptCtx context.Context,
	verifyCtx context.Context,
	objectName string,
	rawSlice []byte,
	mode uploadConditionMode,
	wantSHA bool,
	allow412Fn func() bool,
) (uint32, string, error) {
	localCRC := crc32.Checksum(rawSlice, castagnoliTable)
	sum256 := sha256.Sum256(rawSlice)
	shaHex := hex.EncodeToString(sum256[:])
	ifGen := ""
	if mode == uploadModeExclusiveCreate || mode == uploadModeImmutable {
		ifGen = "0"
	}
	crc, err := c.uploadBytesS3Once(attemptCtx, verifyCtx, objectName, rawSlice, "application/octet-stream", localCRC, mode, ifGen, allow412Fn)
	if err != nil {
		return 0, "", err
	}
	if !wantSHA {
		return crc, "", nil
	}
	return crc, shaHex, nil
}

func hashFileSectionSHA256AndCRC(f *os.File, offset, length int64) (uint32, string, error) {
	return hashFileSectionCRCAndOptionalSHA256(f, offset, length, true)
}

func hashFileSectionCRCAndOptionalSHA256(f *os.File, offset, length int64, wantSHA bool) (uint32, string, error) {
	crcH := crc32.New(castagnoliTable)
	var shaH hash.Hash
	if wantSHA {
		shaH = sha256.New()
	}
	if length == 0 {
		if wantSHA {
			return crcH.Sum32(), emptyPayloadSHA256, nil
		}
		return crcH.Sum32(), "", nil
	}
	bufPtr := uploadFileReadBufPool.Get().(*[]byte)
	defer uploadFileReadBufPool.Put(bufPtr)
	buf := *bufPtr
	sr := io.NewSectionReader(f, offset, length)
	var total int64
	for {
		n, err := sr.Read(buf)
		if n > 0 {
			_, _ = crcH.Write(buf[:n])
			if shaH != nil {
				_, _ = shaH.Write(buf[:n])
			}
			total += int64(n)
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			return 0, "", err
		}
	}
	if total != length {
		return 0, "", fmt.Errorf("short local read while hashing slice: got %d/%d bytes", total, length)
	}
	if shaH != nil {
		return crcH.Sum32(), hex.EncodeToString(shaH.Sum(nil)), nil
	}
	return crcH.Sum32(), "", nil
}

func (c *Client) uploadSliceS3Once(
	attemptCtx, verifyCtx context.Context,
	t uploadTask,
	mode uploadConditionMode,
	wantSHA bool,
	allow412Fn func() bool,
) (uint32, string, error) {
	u, err := c.s3ObjectURL(c.Bucket, t.objectName, nil)
	if err != nil {
		return 0, "", c.redactClientError(err)
	}
	f, err := os.Open(t.localPath)
	if err != nil && os.IsNotExist(err) && t.fallbackPath != "" {
		f, err = os.Open(t.fallbackPath)
	}
	if err != nil {
		return 0, "", err
	}
	defer f.Close()

	// Pre-hash local tmpfs/ephemeral staging slice so every S3 PUT sends exact x-amz-content-sha256
	// over both HTTP (in-cluster MinIO) and HTTPS (AWS S3).
	localCRC, payloadSHA, err := hashFileSectionSHA256AndCRC(f, t.offset, t.length)
	if err != nil {
		return 0, "", err
	}

	watchdog := newStallWatchdog(attemptCtx, c.effectiveUploadStallTimeout())
	defer watchdog.Stop()

	var srcReader io.Reader = io.NewSectionReader(f, t.offset, t.length)
	if t.length > 64*1024 {
		readBufPtr := uploadFileReadBufPool.Get().(*[]byte)
		bufLen := uploadFileReadBufSize
		if t.length < int64(bufLen) {
			bufLen = int(t.length)
		}
		srcReader = &pooledSectionReader{
			sr:  io.NewSectionReader(f, t.offset, t.length),
			buf: (*readBufPtr)[:bufLen],
		}
		defer uploadFileReadBufPool.Put(readBufPtr)
	}
	safeBody := &cancelSafeProgressReader{
		r:        srcReader,
		watchdog: watchdog,
	}
	defer safeBody.CloseAndFence()

	var bodyReader io.Reader = safeBody
	if t.length == 0 {
		bodyReader = http.NoBody
	}
	req, err := http.NewRequestWithContext(watchdog.Context(), http.MethodPut, u, bodyReader)
	if err != nil {
		return 0, "", c.redactClientError(err)
	}
	req.ContentLength = t.length
	req.Header.Set("Content-Type", "application/octet-stream")
	if mode == uploadModeExclusiveCreate || mode == uploadModeImmutable {
		req.Header.Set("If-None-Match", "*")
	}
	if err := c.signS3Request(req, payloadSHA); err != nil {
		return 0, "", c.redactClientError(err)
	}

	resp, err := c.pickHTTPClient().Do(req)
	if err != nil {
		err = c.redactClientError(watchdog.NormalizeError(err))
		metrics.Default().RecordGCSRequest("upload", metrics.StatusClassFromHTTP(0, err))
		return 0, "", err
	}
	watchdog.Touch()
	defer resp.Body.Close()

	respReader := &progressReader{r: resp.Body, watchdog: watchdog}
	respBody, readErr := io.ReadAll(io.LimitReader(respReader, maxGCSMetadataResponseBytes))
	_, _ = io.Copy(io.Discard, respReader)
	safeBody.CloseAndFence()
	if readErr != nil {
		readErr = c.redactClientError(watchdog.NormalizeError(readErr))
		metrics.Default().RecordGCSRequest("upload", metrics.StatusClassFromHTTP(0, readErr))
		return 0, "", readErr
	}
	metrics.Default().RecordGCSRequest("upload", metrics.StatusClassFromHTTP(resp.StatusCode, nil))

	if resp.StatusCode == http.StatusPreconditionFailed && mode == uploadModeImmutable {
		if allow412Fn != nil && !allow412Fn() {
			return 0, "", &immutableConflictError{
				ObjectName: t.objectName,
				Reason:     "unexpected pre-existing page-server chunk on unhedged initial upload attempt",
			}
		}
		if vErr := c.verifyExistingImmutableObjectOn412(verifyCtx, t.objectName, t.length, localCRC, payloadSHA); vErr != nil {
			return 0, "", vErr
		}
		if !wantSHA {
			return localCRC, "", nil
		}
		return localCRC, payloadSHA, nil
	}

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		ra, hasRA := parseRetryAfterHeader(resp.Header.Get("Retry-After"))
		return 0, "", &gcsHTTPStatusError{
			Backend:    s3StorageLabel,
			Op:         "upload",
			ObjectName: t.objectName,
			StatusCode: resp.StatusCode,
			Body:       c.redactClientText(string(respBody)),
			RetryAfter: ra,
			HasRetry:   hasRA,
		}
	}
	if safeBody.BytesRead() != t.length {
		return 0, "", fmt.Errorf("S3 upload verification failed: short request body read (%d/%d bytes) on %s", safeBody.BytesRead(), t.length, t.objectName)
	}
	if hdrCRC := strings.TrimSpace(resp.Header.Get("X-Amz-Checksum-Crc32c")); hdrCRC != "" {
		if remoteCRC, ok := decodeCRC32CBase64(hdrCRC); !ok || remoteCRC != localCRC {
			return 0, "", fmt.Errorf("S3 upload CRC32C mismatch on %s", t.objectName)
		}
	}
	if !wantSHA {
		return localCRC, "", nil
	}
	return localCRC, payloadSHA, nil
}

func (c *Client) getObjectMetadataS3Once(ctx context.Context, objectName string) (*ObjectMetadata, error) {
	u, err := c.s3ObjectURL(c.Bucket, objectName, nil)
	if err != nil {
		return nil, c.redactClientError(err)
	}
	watchdog := newStallWatchdog(ctx, c.effectiveDownloadStallTimeout())
	defer watchdog.Stop()

	req, err := http.NewRequestWithContext(watchdog.Context(), http.MethodHead, u, nil)
	if err != nil {
		return nil, c.redactClientError(err)
	}
	if err := c.signS3Request(req, emptyPayloadSHA256); err != nil {
		return nil, c.redactClientError(err)
	}
	resp, err := c.pickHTTPClient().Do(req)
	if err != nil {
		err = c.redactClientError(watchdog.NormalizeError(err))
		metrics.Default().RecordGCSRequest("metadata", metrics.StatusClassFromHTTP(0, err))
		return nil, err
	}
	watchdog.Touch()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	resp.Body.Close()
	metrics.Default().RecordGCSRequest("metadata", metrics.StatusClassFromHTTP(resp.StatusCode, nil))

	if resp.StatusCode == http.StatusOK {
		return parseS3ObjectMetadataHeaders(resp.Header, c.Bucket, objectName)
	}
	ra, hasRA := parseRetryAfterHeader(resp.Header.Get("Retry-After"))
	return nil, &gcsHTTPStatusError{
		Backend:    s3StorageLabel,
		Op:         "metadata",
		ObjectName: objectName,
		StatusCode: resp.StatusCode,
		Body:       "",
		RetryAfter: ra,
		HasRetry:   hasRA,
	}
}

func parseByteRangeBounds(rangeHeader string) (int64, int64, bool) {
	trimmed := strings.TrimSpace(rangeHeader)
	if !strings.HasPrefix(trimmed, "bytes=") {
		return 0, 0, false
	}
	spec := strings.TrimPrefix(trimmed, "bytes=")
	dash := strings.IndexByte(spec, '-')
	if dash <= 0 || dash >= len(spec)-1 {
		return 0, 0, false
	}
	start, err1 := strconv.ParseInt(spec[:dash], 10, 64)
	end, err2 := strconv.ParseInt(spec[dash+1:], 10, 64)
	if err1 != nil || err2 != nil || start < 0 || end < start {
		return 0, 0, false
	}
	return start, end, true
}

func readBoundedRangeOrFullBody(r io.Reader, rangeHeader, objectName string) ([]byte, error) {
	if start, end, ok := parseByteRangeBounds(rangeHeader); ok {
		maxBytes := end - start + 1
		body, err := io.ReadAll(io.LimitReader(r, maxBytes+1))
		if err != nil {
			return nil, err
		}
		if int64(len(body)) > maxBytes {
			return nil, fmt.Errorf("ranged download on %s exceeded requested %d bytes (%s)", objectName, maxBytes, rangeHeader)
		}
		return body, nil
	}
	return io.ReadAll(r)
}

func validateRangeDownloadResponse(resp *http.Response, rangeHeader string, body []byte, objectName string) error {
	start, end, ok := parseByteRangeBounds(rangeHeader)
	if !ok {
		return nil
	}
	maxBytes := end - start + 1
	if int64(len(body)) > maxBytes {
		return fmt.Errorf("ranged download on %s exceeded requested %d bytes (%s)", objectName, maxBytes, rangeHeader)
	}
	cr := strings.TrimSpace(resp.Header.Get("Content-Range"))
	if cr == "" {
		return nil
	}
	if !strings.HasPrefix(cr, "bytes ") {
		return fmt.Errorf("invalid Content-Range %q on ranged download %s", cr, objectName)
	}
	rest := strings.TrimSpace(strings.TrimPrefix(cr, "bytes "))
	slash := strings.IndexByte(rest, '/')
	if slash <= 0 {
		return fmt.Errorf("invalid Content-Range %q on ranged download %s", cr, objectName)
	}
	span := rest[:slash]
	dash := strings.IndexByte(span, '-')
	if dash <= 0 || dash >= len(span)-1 {
		return fmt.Errorf("invalid Content-Range %q on ranged download %s", cr, objectName)
	}
	gotStart, err1 := strconv.ParseInt(span[:dash], 10, 64)
	gotEnd, err2 := strconv.ParseInt(span[dash+1:], 10, 64)
	if err1 != nil || err2 != nil || gotStart != start || gotEnd < gotStart || gotEnd > end {
		return fmt.Errorf("Content-Range %q mismatch on %s (requested %s)", cr, objectName, rangeHeader)
	}
	expectedLen := gotEnd - gotStart + 1
	if int64(len(body)) != expectedLen {
		return fmt.Errorf("ranged download body length mismatch on %s: got %d bytes, Content-Range %q expects %d", objectName, len(body), cr, expectedLen)
	}
	return nil
}

func (c *Client) downloadBytesS3OnceStatus(ctx context.Context, objectName, rangeHeader string) ([]byte, string, int, error) {
	u, err := c.s3ObjectURL(c.Bucket, objectName, nil)
	if err != nil {
		return nil, "", 0, c.redactClientError(err)
	}
	watchdog := newStallWatchdog(ctx, c.effectiveDownloadStallTimeout())
	defer watchdog.Stop()
	attemptCtx := watchdog.Context()

	req, err := http.NewRequestWithContext(attemptCtx, http.MethodGet, u, nil)
	if err != nil {
		return nil, "", 0, c.redactClientError(err)
	}
	if rangeHeader != "" {
		req.Header.Set("Range", rangeHeader)
	}
	if err := c.signS3Request(req, emptyPayloadSHA256); err != nil {
		return nil, "", 0, c.redactClientError(err)
	}
	resp, err := c.pickHTTPClient().Do(req)
	if err != nil {
		err = c.redactClientError(watchdog.NormalizeError(err))
		metrics.Default().RecordGCSRequest("download", metrics.StatusClassFromHTTP(0, err))
		return nil, "", 0, err
	}
	defer resp.Body.Close()
	watchdog.Touch()

	if resp.StatusCode == http.StatusNotFound {
		_, _ = io.Copy(io.Discard, io.LimitReader(&progressReader{r: resp.Body, watchdog: watchdog}, 4096))
		metrics.Default().RecordGCSRequest("download", metrics.StatusClassFromHTTP(resp.StatusCode, nil))
		return nil, "", http.StatusNotFound, nil
	}
	okStatus := (rangeHeader == "" && resp.StatusCode == http.StatusOK) ||
		(rangeHeader != "" && resp.StatusCode == http.StatusPartialContent)
	if !okStatus {
		body, _ := io.ReadAll(io.LimitReader(&progressReader{r: resp.Body, watchdog: watchdog}, maxGCSMetadataResponseBytes))
		metrics.Default().RecordGCSRequest("download", metrics.StatusClassFromHTTP(resp.StatusCode, nil))
		ra, hasRA := parseRetryAfterHeader(resp.Header.Get("Retry-After"))
		return nil, "", resp.StatusCode, &gcsHTTPStatusError{
			Backend:    s3StorageLabel,
			Op:         "download",
			ObjectName: objectName,
			StatusCode: resp.StatusCode,
			Body:       c.redactClientText(string(body)),
			RetryAfter: ra,
			HasRetry:   hasRA,
		}
	}
	body, readErr := readBoundedRangeOrFullBody(&progressReader{r: resp.Body, watchdog: watchdog}, rangeHeader, objectName)
	if readErr != nil {
		readErr = c.redactClientError(watchdog.NormalizeError(readErr))
		metrics.Default().RecordGCSRequest("download", metrics.StatusClassFromHTTP(0, readErr))
		return nil, "", resp.StatusCode, readErr
	}
	if resp.ContentLength >= 0 && int64(len(body)) != resp.ContentLength {
		metrics.Default().RecordGCSRequest("download", "transport_error")
		return nil, "", resp.StatusCode, watchdog.NormalizeError(
			fmt.Errorf("short read on %s: got %d bytes, Content-Length %d", objectName, len(body), resp.ContentLength))
	}
	if rangeHeader != "" {
		if rErr := validateRangeDownloadResponse(resp, rangeHeader, body, objectName); rErr != nil {
			metrics.Default().RecordGCSRequest("download", "transport_error")
			return nil, "", resp.StatusCode, rErr
		}
	}
	metrics.Default().RecordGCSRequest("download", metrics.StatusClassFromHTTP(resp.StatusCode, nil))
	if rangeHeader == "" {
		if crcHdr := strings.TrimSpace(resp.Header.Get("X-Amz-Checksum-Crc32c")); crcHdr != "" {
			if hdrCRC, ok := decodeCRC32CBase64(crcHdr); ok {
				gotCRC := crc32.Checksum(body, castagnoliTable)
				if gotCRC != hdrCRC {
					return nil, "", resp.StatusCode, fmt.Errorf("CRC32C mismatch on %s: got %#08x, X-Amz-Checksum-Crc32c %#08x", objectName, gotCRC, hdrCRC)
				}
			}
		}
	}
	return body, strings.TrimSpace(resp.Header.Get("ETag")), resp.StatusCode, nil
}

func (c *Client) downloadSliceS3Once(ctx context.Context, t downloadTask, buf []byte) (int64, error) {
	u, err := c.s3ObjectURL(c.Bucket, t.objectName, nil)
	if err != nil {
		return 0, c.redactClientError(err)
	}
	watchdog := newStallWatchdog(ctx, c.effectiveDownloadStallTimeout())
	defer watchdog.Stop()
	attemptCtx := watchdog.Context()

	req, err := http.NewRequestWithContext(attemptCtx, http.MethodGet, u, nil)
	if err != nil {
		return 0, c.redactClientError(err)
	}
	if err := c.signS3Request(req, emptyPayloadSHA256); err != nil {
		return 0, c.redactClientError(err)
	}
	resp, err := c.pickHTTPClient().Do(req)
	if err != nil {
		err = c.redactClientError(watchdog.NormalizeError(err))
		metrics.Default().RecordGCSRequest("download", metrics.StatusClassFromHTTP(0, err))
		return 0, err
	}
	defer resp.Body.Close()
	watchdog.Touch()

	if resp.StatusCode != http.StatusOK {
		metrics.Default().RecordGCSRequest("download", metrics.StatusClassFromHTTP(resp.StatusCode, nil))
		body, _ := io.ReadAll(io.LimitReader(&progressReader{r: resp.Body, watchdog: watchdog}, 1024))
		ra, hasRA := parseRetryAfterHeader(resp.Header.Get("Retry-After"))
		return 0, &gcsHTTPStatusError{
			Backend:    s3StorageLabel,
			Op:         "download",
			ObjectName: t.objectName,
			StatusCode: resp.StatusCode,
			Body:       c.redactClientText(string(body)),
			RetryAfter: ra,
			HasRetry:   hasRA,
		}
	}

	return c.streamDownloadResponseToTask(resp, watchdog, t, buf)
}

func (c *Client) streamDownloadResponseToTask(resp *http.Response, watchdog *stallWatchdog, t downloadTask, buf []byte) (int64, error) {
	f := t.file
	if f == nil {
		var openErr error
		f, openErr = os.OpenFile(t.localPath, os.O_WRONLY|syscall.O_NOFOLLOW, 0)
		if openErr != nil {
			return 0, openErr
		}
		defer f.Close()
	}
	if len(buf) == 0 {
		buf = make([]byte, downloadWriteBlockSize)
	}

	wireCRCHasher := crc32.New(castagnoliTable)
	wireReader := &countingHashReader{
		r:   &progressReader{r: resp.Body, watchdog: watchdog},
		crc: wireCRCHasher,
	}

	var srcReader io.Reader = wireReader
	var dec *zstd.Decoder
	if t.encoding == ChunkEncodingZstd {
		dec = zstdDecoderPool.Get().(*zstd.Decoder)
		if resetErr := dec.Reset(wireReader); resetErr != nil {
			resetErr = watchdog.NormalizeError(resetErr)
			zstdDecoderPool.Put(dec)
			metrics.Default().RecordGCSRequest("download", metrics.StatusClassFromHTTP(0, resetErr))
			return 0, fmt.Errorf("reset zstd decoder for %s: %w", t.objectName, resetErr)
		}
		defer func() {
			_ = dec.Reset(nil)
			zstdDecoderPool.Put(dec)
		}()
		srcReader = dec
	}

	plainCRCHasher := crc32.New(castagnoliTable)
	var plainSHAHasher hash.Hash
	if t.expectedSHA256 != "" {
		plainSHAHasher = sha256.New()
	}
	var downloaded int64
	offset := t.offset
	for {
		n, readErr := io.ReadFull(srcReader, buf)
		if n > 0 {
			if t.hasExpectedLen && downloaded+int64(n) > t.expectedLen {
				metrics.Default().RecordGCSRequest("download", "transport_error")
				return 0, fmt.Errorf("oversized read on %s: exceeded expected %d bytes", t.objectName, t.expectedLen)
			}
			if t.encoding == ChunkEncodingZstd {
				_, _ = plainCRCHasher.Write(buf[:n])
			}
			if plainSHAHasher != nil {
				_, _ = plainSHAHasher.Write(buf[:n])
			}
			if _, writeErr := f.WriteAt(buf[:n], offset); writeErr != nil {
				return 0, writeErr
			}
			offset += int64(n)
			downloaded += int64(n)
		}
		if readErr == io.EOF || readErr == io.ErrUnexpectedEOF {
			break
		}
		if readErr != nil {
			readErr = c.redactClientError(watchdog.NormalizeError(readErr))
			metrics.Default().RecordGCSRequest("download", metrics.StatusClassFromHTTP(0, readErr))
			return 0, readErr
		}
	}

	if t.hasExpectedLen && downloaded != t.expectedLen {
		metrics.Default().RecordGCSRequest("download", "transport_error")
		return 0, watchdog.NormalizeError(
			fmt.Errorf("short read on %s: got %d bytes, expected %d", t.objectName, downloaded, t.expectedLen))
	}
	if t.expectedWireLen > 0 && wireReader.count != t.expectedWireLen {
		metrics.Default().RecordGCSRequest("download", "transport_error")
		return 0, watchdog.NormalizeError(
			fmt.Errorf("short wire read on %s: got %d bytes, expected %d", t.objectName, wireReader.count, t.expectedWireLen))
	}
	if resp.ContentLength >= 0 && wireReader.count != resp.ContentLength {
		metrics.Default().RecordGCSRequest("download", "transport_error")
		return 0, watchdog.NormalizeError(
			fmt.Errorf("short read on %s: got %d wire bytes, Content-Length %d", t.objectName, wireReader.count, resp.ContentLength))
	}
	metrics.Default().RecordGCSRequest("download", "2xx")
	wireCRC := wireCRCHasher.Sum32()
	if hdrCRC, ok := extractGoogHashCRC32C(resp.Header.Values("X-Goog-Hash")); ok && wireCRC != hdrCRC {
		return 0, fmt.Errorf("CRC32C mismatch on %s: got %#08x, X-Goog-Hash expected %#08x", t.objectName, wireCRC, hdrCRC)
	}
	if crcHdr := strings.TrimSpace(resp.Header.Get("X-Amz-Checksum-Crc32c")); crcHdr != "" {
		if hdrCRC, ok := decodeCRC32CBase64(crcHdr); ok && wireCRC != hdrCRC {
			return 0, fmt.Errorf("CRC32C mismatch on %s: got %#08x, X-Amz-Checksum-Crc32c expected %#08x", t.objectName, wireCRC, hdrCRC)
		}
	}
	gotPlainCRC := wireCRC
	if t.encoding == ChunkEncodingZstd {
		gotPlainCRC = plainCRCHasher.Sum32()
	}
	if t.hasExpectedCRC && gotPlainCRC != t.expectedCRC {
		return 0, fmt.Errorf("CRC32C mismatch on %s: got %#08x, index expected %#08x", t.objectName, gotPlainCRC, t.expectedCRC)
	}
	if plainSHAHasher != nil {
		gotSHA := hex.EncodeToString(plainSHAHasher.Sum(nil))
		if !strings.EqualFold(gotSHA, t.expectedSHA256) {
			return 0, fmt.Errorf("SHA-256 mismatch on %s: got %s, index expected %s", t.objectName, gotSHA, t.expectedSHA256)
		}
	}
	return wireReader.count, nil
}

func (c *Client) listObjectsV2S3Once(ctx context.Context, prefix, delimiter string, maxKeys int, contToken string) (gcsListResponse, error) {
	q := url.Values{}
	q.Set("list-type", "2")
	if prefix != "" {
		q.Set("prefix", prefix)
	}
	if delimiter != "" {
		q.Set("delimiter", delimiter)
	}
	if maxKeys > 0 {
		q.Set("max-keys", strconv.Itoa(maxKeys))
	}
	if contToken != "" {
		q.Set("continuation-token", contToken)
	}
	u, err := c.s3ObjectURL(c.Bucket, "", q)
	if err != nil {
		return gcsListResponse{}, c.redactClientError(err)
	}
	watchdog := newStallWatchdog(ctx, c.effectiveDownloadStallTimeout())
	defer watchdog.Stop()

	req, err := http.NewRequestWithContext(watchdog.Context(), http.MethodGet, u, nil)
	if err != nil {
		return gcsListResponse{}, c.redactClientError(err)
	}
	if err := c.signS3Request(req, emptyPayloadSHA256); err != nil {
		return gcsListResponse{}, c.redactClientError(err)
	}
	resp, err := c.pickHTTPClient().Do(req)
	if err != nil {
		err = c.redactClientError(watchdog.NormalizeError(err))
		metrics.Default().RecordGCSRequest("list", metrics.StatusClassFromHTTP(0, err))
		return gcsListResponse{}, err
	}
	watchdog.Touch()
	body, readErr := io.ReadAll(io.LimitReader(&progressReader{r: resp.Body, watchdog: watchdog}, maxListXMLResponseBytes+1))
	resp.Body.Close()
	if readErr != nil {
		readErr = c.redactClientError(watchdog.NormalizeError(readErr))
		metrics.Default().RecordGCSRequest("list", metrics.StatusClassFromHTTP(0, readErr))
		return gcsListResponse{}, readErr
	}
	if int64(len(body)) > maxListXMLResponseBytes {
		metrics.Default().RecordGCSRequest("list", "transport_error")
		return gcsListResponse{}, fmt.Errorf("S3 ListObjectsV2 XML response exceeded %d-byte safety limit", maxListXMLResponseBytes)
	}
	metrics.Default().RecordGCSRequest("list", metrics.StatusClassFromHTTP(resp.StatusCode, nil))
	if resp.StatusCode == http.StatusOK {
		return parseListObjectsV2XML(body, true)
	}
	ra, hasRA := parseRetryAfterHeader(resp.Header.Get("Retry-After"))
	return gcsListResponse{}, &gcsHTTPStatusError{
		Backend:    s3StorageLabel,
		Op:         "list",
		ObjectName: prefix,
		StatusCode: resp.StatusCode,
		Body:       c.redactClientText(string(body)),
		RetryAfter: ra,
		HasRetry:   hasRA,
	}
}

func (c *Client) deleteObjectS3Once(ctx context.Context, objectName, ifGenerationMatch string) error {
	doDelete := func(withIfMatch string) (*http.Response, []byte, error) {
		u, err := c.s3ObjectURL(c.Bucket, objectName, nil)
		if err != nil {
			return nil, nil, c.redactClientError(err)
		}
		watchdog := newStallWatchdog(ctx, c.effectiveDownloadStallTimeout())
		defer watchdog.Stop()

		req, err := http.NewRequestWithContext(watchdog.Context(), http.MethodDelete, u, nil)
		if err != nil {
			return nil, nil, c.redactClientError(err)
		}
		if withIfMatch != "" {
			req.Header.Set("If-Match", formatS3ETagForIfMatch(withIfMatch))
		}
		if err := c.signS3Request(req, emptyPayloadSHA256); err != nil {
			return nil, nil, c.redactClientError(err)
		}
		resp, err := c.pickHTTPClient().Do(req)
		if err != nil {
			err = c.redactClientError(watchdog.NormalizeError(err))
			metrics.Default().RecordGCSRequest("delete", metrics.StatusClassFromHTTP(0, err))
			return nil, nil, err
		}
		watchdog.Touch()
		body, _ := io.ReadAll(io.LimitReader(&progressReader{r: resp.Body, watchdog: watchdog}, 1024))
		resp.Body.Close()
		metrics.Default().RecordGCSRequest("delete", metrics.StatusClassFromHTTP(resp.StatusCode, nil))
		return resp, body, nil
	}

	resp, body, err := doDelete(strings.TrimSpace(ifGenerationMatch))
	if err != nil {
		return err
	}
	if resp.StatusCode == http.StatusNoContent || resp.StatusCode == http.StatusOK || resp.StatusCode == http.StatusNotFound {
		return nil
	}
	// Older S3-compatible servers may return 501 Not Implemented on conditional DELETE with If-Match.
	// Fall back to HEAD ETag verification followed by unconditional DELETE, returning ErrPreconditionFailed on mismatch.
	if strings.TrimSpace(ifGenerationMatch) != "" && resp.StatusCode == http.StatusNotImplemented {
		meta, metaErr := c.getObjectMetadataS3Once(ctx, objectName)
		if metaErr != nil {
			var statusErr *gcsHTTPStatusError
			if errors.As(metaErr, &statusErr) && statusErr.StatusCode == http.StatusNotFound {
				return nil
			}
			return metaErr
		}
		if normalizeS3ETag(meta.Generation) != normalizeS3ETag(ifGenerationMatch) {
			return fmt.Errorf("%w: S3 HEAD ETag %q != expected %q on %s",
				ErrPreconditionFailed, meta.Generation, ifGenerationMatch, objectName)
		}
		resp2, body2, err2 := doDelete("")
		if err2 != nil {
			return err2
		}
		if resp2.StatusCode == http.StatusNoContent || resp2.StatusCode == http.StatusOK || resp2.StatusCode == http.StatusNotFound {
			return nil
		}
		ra2, hasRA2 := parseRetryAfterHeader(resp2.Header.Get("Retry-After"))
		return &gcsHTTPStatusError{
			Backend:    s3StorageLabel,
			Op:         "delete",
			ObjectName: objectName,
			StatusCode: resp2.StatusCode,
			Body:       c.redactClientText(string(body2)),
			RetryAfter: ra2,
			HasRetry:   hasRA2,
		}
	}
	ra, hasRA := parseRetryAfterHeader(resp.Header.Get("Retry-After"))
	return &gcsHTTPStatusError{
		Backend:    s3StorageLabel,
		Op:         "delete",
		ObjectName: objectName,
		StatusCode: resp.StatusCode,
		Body:       c.redactClientText(string(body)),
		RetryAfter: ra,
		HasRetry:   hasRA,
	}
}

func (c *Client) computeRemoteObjectDigestsS3Once(ctx context.Context, objectName string, expectedLen int64, generation string, wantSHA bool) (int64, uint32, string, error) {
	u, err := c.s3ObjectURL(c.Bucket, objectName, nil)
	if err != nil {
		return 0, 0, "", c.redactClientError(err)
	}
	watchdog := newStallWatchdog(ctx, c.effectiveDownloadStallTimeout())
	defer watchdog.Stop()

	req, err := http.NewRequestWithContext(watchdog.Context(), http.MethodGet, u, nil)
	if err != nil {
		return 0, 0, "", c.redactClientError(err)
	}
	if gen := strings.TrimSpace(generation); gen != "" {
		req.Header.Set("If-Match", formatS3ETagForIfMatch(gen))
	}
	if err := c.signS3Request(req, emptyPayloadSHA256); err != nil {
		return 0, 0, "", c.redactClientError(err)
	}
	resp, err := c.pickHTTPClient().Do(req)
	if err != nil {
		err = c.redactClientError(watchdog.NormalizeError(err))
		metrics.Default().RecordGCSRequest("download", metrics.StatusClassFromHTTP(0, err))
		return 0, 0, "", err
	}
	defer resp.Body.Close()
	watchdog.Touch()
	if resp.StatusCode != http.StatusOK {
		metrics.Default().RecordGCSRequest("download", metrics.StatusClassFromHTTP(resp.StatusCode, nil))
		body, _ := io.ReadAll(io.LimitReader(&progressReader{r: resp.Body, watchdog: watchdog}, 1024))
		ra, hasRA := parseRetryAfterHeader(resp.Header.Get("Retry-After"))
		return 0, 0, "", &gcsHTTPStatusError{
			Backend:    s3StorageLabel,
			Op:         "download",
			ObjectName: objectName,
			StatusCode: resp.StatusCode,
			Body:       c.redactClientText(string(body)),
			RetryAfter: ra,
			HasRetry:   hasRA,
		}
	}
	return c.hashRemoteDigestBody(resp, watchdog, objectName, expectedLen, wantSHA)
}

func (c *Client) hashRemoteDigestBody(resp *http.Response, watchdog *stallWatchdog, objectName string, expectedLen int64, wantSHA bool) (int64, uint32, string, error) {
	crcH := crc32.New(castagnoliTable)
	var dstWriter io.Writer = crcH
	var shaH hash.Hash
	if wantSHA {
		shaH = sha256.New()
		dstWriter = io.MultiWriter(crcH, shaH)
	}
	limit := max(int64(0), expectedLen) + 1
	copyBuf := acquireDownloadWorkerBuf(min(int(max(expectedLen, int64(4096))), downloadWriteBlockSize))
	n, copyErr := io.CopyBuffer(dstWriter, io.LimitReader(&progressReader{r: resp.Body, watchdog: watchdog}, limit), copyBuf)
	releaseDownloadWorkerBuf(copyBuf)
	if copyErr != nil {
		copyErr = c.redactClientError(watchdog.NormalizeError(copyErr))
		metrics.Default().RecordGCSRequest("download", metrics.StatusClassFromHTTP(0, copyErr))
		return 0, 0, "", copyErr
	}
	if resp.ContentLength >= 0 && n < resp.ContentLength && n <= expectedLen {
		metrics.Default().RecordGCSRequest("download", "transport_error")
		return 0, 0, "", fmt.Errorf("short read on %s for 412 body check: got %d bytes, Content-Length %d", objectName, n, resp.ContentLength)
	}
	metrics.Default().RecordGCSRequest("download", metrics.StatusClassFromHTTP(resp.StatusCode, nil))
	var shaHex string
	if shaH != nil {
		shaHex = hex.EncodeToString(shaH.Sum(nil))
	}
	return n, crcH.Sum32(), shaHex, nil
}

func (c *Client) prewarmS3ShardBarrierOnce(
	ctx context.Context,
	hc *http.Client,
	onHeaders func(),
	drainGate <-chan struct{},
) error {
	q := url.Values{}
	q.Set("list-type", "2")
	q.Set("max-keys", "1")
	if prefix := c.snapshotRootPrefix(); prefix != "" {
		q.Set("prefix", prefix+"/")
	}
	u, err := c.s3ObjectURL(c.Bucket, "", q)
	if err != nil {
		if onHeaders != nil {
			onHeaders()
		}
		return c.redactClientError(err)
	}
	watchdog := newStallWatchdog(ctx, c.effectiveDownloadStallTimeout())
	defer watchdog.Stop()
	attemptCtx := watchdog.Context()

	req, err := http.NewRequestWithContext(attemptCtx, http.MethodGet, u, nil)
	if err != nil {
		if onHeaders != nil {
			onHeaders()
		}
		return c.redactClientError(err)
	}
	if err := c.signS3Request(req, emptyPayloadSHA256); err != nil {
		if onHeaders != nil {
			onHeaders()
		}
		return c.redactClientError(err)
	}
	resp, doErr := hc.Do(req)
	if onHeaders != nil {
		onHeaders()
	}
	if doErr != nil {
		doErr = c.redactClientError(watchdog.NormalizeError(doErr))
		metrics.Default().RecordGCSRequest("prewarm", metrics.StatusClassFromHTTP(0, doErr))
		return doErr
	}
	watchdog.Touch()
	if drainGate != nil {
		waitTimer := time.NewTimer(1500 * time.Millisecond)
		select {
		case <-drainGate:
		case <-waitTimer.C:
		case <-attemptCtx.Done():
		}
		waitTimer.Stop()
	}
	body, readErr := io.ReadAll(io.LimitReader(&progressReader{r: resp.Body, watchdog: watchdog}, 64*1024))
	_, _ = io.Copy(io.Discard, &progressReader{r: resp.Body, watchdog: watchdog})
	_ = resp.Body.Close()
	if readErr != nil {
		readErr = c.redactClientError(watchdog.NormalizeError(readErr))
		metrics.Default().RecordGCSRequest("prewarm", metrics.StatusClassFromHTTP(0, readErr))
		return readErr
	}
	metrics.Default().RecordGCSRequest("prewarm", metrics.StatusClassFromHTTP(resp.StatusCode, nil))
	if (resp.StatusCode >= 200 && resp.StatusCode < 400) ||
		resp.StatusCode == http.StatusForbidden ||
		resp.StatusCode == http.StatusNotFound {
		return nil
	}
	ra, hasRA := parseRetryAfterHeader(resp.Header.Get("Retry-After"))
	return &gcsHTTPStatusError{
		Backend:    s3StorageLabel,
		Op:         "prewarm",
		ObjectName: c.Bucket,
		StatusCode: resp.StatusCode,
		Body:       c.redactClientText(string(body)),
		RetryAfter: ra,
		HasRetry:   hasRA,
	}
}

func (c *Client) checkBucketAccessS3(ctx context.Context) (string, error) {
	if c == nil || strings.TrimSpace(c.Bucket) == "" {
		return "", fmt.Errorf("S3 bucket name is empty")
	}
	prefix := c.workloadsBasePrefix()
	err := c.doWithGCSRetry(ctx, "list", prefix, func(_ int) error {
		_, lErr := c.listObjectsV2S3Once(ctx, prefix, "", 1, "")
		return lErr
	})
	if err != nil {
		return "", err
	}
	return c.s3Region(), nil
}

// DownloadObjectRange fetches the inclusive byte range [start, end] of objectName across
// S3, GCS XML API, and GCS JSON API backends.
func (c *Client) DownloadObjectRange(ctx context.Context, objectName string, start, end int64) ([]byte, error) {
	if c == nil {
		return nil, fmt.Errorf("nil gcsstore Client")
	}
	if start < 0 || end < start {
		return nil, fmt.Errorf("invalid byte range %d-%d", start, end)
	}
	rangeHdr := fmt.Sprintf("bytes=%d-%d", start, end)
	var out []byte
	err := c.doWithGCSRetry(ctx, "download", objectName, func(_ int) error {
		data, code, attemptErr := c.downloadBytesRangeOnceStatus(ctx, objectName, rangeHdr)
		if attemptErr != nil {
			return attemptErr
		}
		if code == http.StatusNotFound {
			return &gcsHTTPStatusError{
				Backend:    c.storageLabel(),
				Op:         "download",
				ObjectName: objectName,
				StatusCode: http.StatusNotFound,
			}
		}
		out = data
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}
