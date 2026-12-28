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

package gang

import (
	"fmt"
	"net/netip"
	"strings"

	corev1 "k8s.io/api/core/v1"
)

// IndexedJobHostnames returns every DNS form a peer or launcher may resolve for completion index.
// Always includes the short hostname "<job>-<i>"; appends subdomain-qualified forms when subdomain is set.
func IndexedJobHostnames(jobName, subdomain, namespace, clusterDomain string, index int) []string {
	return PodSubdomainHostnames(fmt.Sprintf("%s-%d", jobName, index), subdomain, namespace, clusterDomain)
}

// PodSubdomainHostnames returns DNS forms for a Pod backed by a headless Service subdomain.
// Always includes short; appends subdomain-qualified forms when subdomain is non-empty.
func PodSubdomainHostnames(short, subdomain, namespace, clusterDomain string) []string {
	sub := strings.TrimSpace(subdomain)
	if sub == "" {
		return []string{short}
	}
	ns := strings.TrimSpace(namespace)
	domain := strings.TrimSpace(clusterDomain)
	if domain == "" {
		domain = DefaultClusterDomain
	}
	names := []string{
		short,
		fmt.Sprintf("%s.%s", short, sub),
	}
	if ns != "" {
		names = append(names,
			fmt.Sprintf("%s.%s.%s", short, sub, ns),
			fmt.Sprintf("%s.%s.%s.svc", short, sub, ns),
			fmt.Sprintf("%s.%s.%s.svc.%s", short, sub, ns, domain),
		)
	}
	return names
}

// PodServiceHostnames returns DNS forms for a Pod exposed via a per-Pod headless Service matching short.
func PodServiceHostnames(short, namespace, clusterDomain string) []string {
	ns := strings.TrimSpace(namespace)
	if ns == "" {
		return []string{short}
	}
	domain := strings.TrimSpace(clusterDomain)
	if domain == "" {
		domain = DefaultClusterDomain
	}
	return []string{
		short,
		fmt.Sprintf("%s.%s", short, ns),
		fmt.Sprintf("%s.%s.svc", short, ns),
		fmt.Sprintf("%s.%s.svc.%s", short, ns, domain),
	}
}

// BuildHostAliases constructs one HostAlias per gang member (including the caller's self-alias
// so torchrun host election matches VIP 0 on rank 0).
func BuildHostAliases(size int, vipCIDR netip.Prefix, hostnames func(int) []string) ([]corev1.HostAlias, error) {
	if size <= 0 || hostnames == nil {
		return nil, nil
	}
	if limit := MaxMembersForCIDR(vipCIDR); size > limit {
		return nil, fmt.Errorf("gang size %d exceeds VIP CIDR %s maximum supported capacity (%d)", size, vipCIDR, limit)
	}
	aliases := make([]corev1.HostAlias, 0, size)
	for i := 0; i < size; i++ {
		vip, err := MemberVIP(vipCIDR, i)
		if err != nil {
			return nil, err
		}
		raw := hostnames(i)
		seen := make(map[string]bool, len(raw))
		names := make([]string, 0, len(raw))
		for _, n := range raw {
			t := strings.TrimSpace(n)
			if t == "" || seen[t] {
				continue
			}
			seen[t] = true
			names = append(names, t)
		}
		if len(names) == 0 {
			continue
		}
		aliases = append(aliases, corev1.HostAlias{
			IP:        vip.String(),
			Hostnames: names,
		})
	}
	return aliases, nil
}

// MergeHostAliases appends gang aliases onto existing Pod HostAliases while removing any stale
// duplicate IP or hostname mapping (keeping unrelated user entries intact and idempotent).
func MergeHostAliases(existing, added []corev1.HostAlias) []corev1.HostAlias {
	if len(added) == 0 {
		return existing
	}
	addedIPs := make(map[string]bool, len(added))
	addedNames := make(map[string]bool, len(added)*4)
	for _, a := range added {
		addedIPs[strings.TrimSpace(a.IP)] = true
		for _, h := range a.Hostnames {
			addedNames[strings.ToLower(strings.TrimSpace(h))] = true
		}
	}
	out := make([]corev1.HostAlias, 0, len(existing)+len(added))
	for _, e := range existing {
		if addedIPs[strings.TrimSpace(e.IP)] {
			continue
		}
		kept := make([]string, 0, len(e.Hostnames))
		for _, h := range e.Hostnames {
			if !addedNames[strings.ToLower(strings.TrimSpace(h))] {
				kept = append(kept, h)
			}
		}
		if len(kept) > 0 {
			out = append(out, corev1.HostAlias{IP: e.IP, Hostnames: kept})
		}
	}
	for _, a := range added {
		out = append(out, corev1.HostAlias{
			IP:        a.IP,
			Hostnames: append([]string(nil), a.Hostnames...),
		})
	}
	return out
}

// PodAnnotationsBytes returns the total key+value byte length of anns, matching
// Kubernetes annotation size accounting.
func PodAnnotationsBytes(anns map[string]string) int {
	total := 0
	for k, v := range anns {
		total += len(k) + len(v)
	}
	return total
}

// HostAliasesBytes returns the aggregate IP and hostname byte length of aliases.
func HostAliasesBytes(aliases []corev1.HostAlias) int {
	total := 0
	for _, a := range aliases {
		total += len(a.IP)
		for _, h := range a.Hostnames {
			total += len(h)
		}
	}
	return total
}

// ValidatePodMetadataBudget verifies that projected Pod annotations (accounting for a
// full-size AnnGangDirective without double-counting an existing value) and merged
// HostAliases stay within MaxPodMetadataBytes (240 KiB).
func ValidatePodMetadataBudget(anns map[string]string, aliases []corev1.HostAlias, projectedDirectiveBytes int) error {
	annBytes := PodAnnotationsBytes(anns)
	if projectedDirectiveBytes > 0 {
		existing, hasExisting := anns[AnnGangDirective]
		if !hasExisting {
			annBytes += len(AnnGangDirective) + projectedDirectiveBytes
		} else if projectedDirectiveBytes > len(existing) {
			annBytes += projectedDirectiveBytes - len(existing)
		}
	}
	if annBytes > MaxPodMetadataBytes {
		return fmt.Errorf("projected Pod annotations (%d bytes) exceed %d-byte gang metadata limit", annBytes, MaxPodMetadataBytes)
	}
	aliasBytes := HostAliasesBytes(aliases)
	if annBytes+aliasBytes > MaxPodMetadataBytes {
		return fmt.Errorf("projected Pod annotations and hostAliases (%d bytes) exceed %d-byte gang metadata limit", annBytes+aliasBytes, MaxPodMetadataBytes)
	}
	return nil
}
