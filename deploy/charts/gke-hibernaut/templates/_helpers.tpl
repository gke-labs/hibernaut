{{/*
Copyright 2026 Google LLC

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    https://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/}}
{{- /*
SPDX-FileCopyrightText: Copyright 2026 Google LLC
*/ -}}
{{- define "gke-hibernaut.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "gke-hibernaut.labels" -}}
helm.sh/chart: {{ .Chart.Name }}-{{ .Chart.Version | replace "+" "_" }}
app.kubernetes.io/part-of: gke-hibernaut
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end -}}

{{- define "gke-hibernaut.bool" -}}
{{- if kindIs "bool" . -}}
{{- if . -}}true{{- end -}}
{{- else if kindIs "string" . -}}
{{- $v := lower (trim .) -}}
{{- if eq $v "true" -}}true{{- else if eq $v "false" -}}{{- else -}}
{{- fail (printf "chart boolean value must be true or false, got %q" .) -}}
{{- end -}}
{{- else -}}
{{- fail (printf "chart boolean value must be true or false, got %s (%v)" (kindOf .) .) -}}
{{- end -}}
{{- end -}}

{{- define "gke-hibernaut.boolStr" -}}
{{- if (include "gke-hibernaut.bool" .) -}}"true"{{- else -}}"false"{{- end -}}
{{- end -}}

{{- define "gke-hibernaut.boolOrDefault" -}}
{{- if and (kindIs "map" .map) (hasKey .map .key) (not (kindIs "invalid" (index .map .key))) -}}
{{- include "gke-hibernaut.bool" (index .map .key) -}}
{{- else if .default -}}
true
{{- end -}}
{{- end -}}

{{- define "gke-hibernaut.boolStrOrDefault" -}}
{{- if (include "gke-hibernaut.boolOrDefault" .) -}}"true"{{- else -}}"false"{{- end -}}
{{- end -}}

{{- define "gke-hibernaut.storageProvider" -}}
{{- $p := "gcs" -}}
{{- if and (hasKey .Values "storage") (kindIs "map" .Values.storage) (hasKey .Values.storage "provider") (not (kindIs "invalid" .Values.storage.provider)) -}}
{{- $p = lower (trim (toString .Values.storage.provider)) -}}
{{- end -}}
{{- if not (or (eq $p "gcs") (eq $p "s3")) -}}
{{- fail (printf "storage.provider %q must be \"gcs\" or \"s3\"" $p) -}}
{{- end -}}
{{- $p -}}
{{- end -}}

{{- define "gke-hibernaut.renderComputeClasses" -}}
{{- $enabled := include "gke-hibernaut.bool" .Values.computeClasses.enabled -}}
{{- $provider := include "gke-hibernaut.storageProvider" . -}}
{{- $force := "" -}}
{{- if and (hasKey .Values "computeClasses") (kindIs "map" .Values.computeClasses) -}}
{{- $force = include "gke-hibernaut.boolOrDefault" (dict "map" .Values.computeClasses "key" "forceRender" "default" false) -}}
{{- end -}}
{{- if and $enabled (or (eq $provider "gcs") $force) -}}true{{- end -}}
{{- end -}}

{{- define "gke-hibernaut.gcsProtocol" -}}
{{- $raw := "auto" -}}
{{- if and (hasKey .Values "gcs") (kindIs "map" .Values.gcs) (hasKey .Values.gcs "protocol") (not (kindIs "invalid" .Values.gcs.protocol)) -}}
{{- $raw = lower (trim (toString .Values.gcs.protocol)) -}}
{{- end -}}
{{- if not (or (eq $raw "auto") (eq $raw "json") (eq $raw "xml")) -}}
{{- fail (printf "gcs.protocol %q must be \"auto\", \"json\", or \"xml\"" $raw) -}}
{{- end -}}
{{- $raw -}}
{{- end -}}

{{- define "gke-hibernaut.validateBucketName" -}}
{{- $field := .field -}}
{{- $b := trim (toString .bucket) -}}
{{- if or (eq $b "") (not (regexMatch "^[a-z0-9][a-z0-9._-]{1,220}[a-z0-9]$" $b)) (contains ".." $b) -}}
{{- fail (printf "%s contains invalid GCS bucket name %q (must match ^[a-z0-9][a-z0-9._-]{1,220}[a-z0-9]$ without consecutive dots)" $field $b) -}}
{{- end -}}
{{- range $label := splitList "." $b -}}
{{- if or (lt (len $label) 1) (gt (len $label) 63) -}}
{{- fail (printf "%s contains invalid GCS bucket name %q (each dot-separated label must be 1 to 63 characters)" $field $b) -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{- define "gke-hibernaut.validateBucketRouting" -}}
{{- $provider := include "gke-hibernaut.storageProvider" . -}}
{{- $gcs := dict -}}
{{- if and (hasKey .Values "gcs") (kindIs "map" .Values.gcs) -}}
{{- $gcs = .Values.gcs -}}
{{- end -}}
{{- $explicitBucket := (index $gcs "bucket" | default "" | toString | trim) -}}
{{- $localBucket := (index $gcs "localBucket" | default "" | toString | trim) -}}
{{- $byZoneVals := dict -}}
{{- if and (hasKey $gcs "bucketsByZone") (not (kindIs "invalid" (index $gcs "bucketsByZone"))) -}}
{{- $rawByZone := index $gcs "bucketsByZone" -}}
{{- if not (kindIs "map" $rawByZone) -}}
{{- fail (printf "gcs.bucketsByZone must be a map of GCE zone to GCS bucket name, got %s" (kindOf $rawByZone)) -}}
{{- end -}}
{{- $firstRegion := "" -}}
{{- $firstZone := "" -}}
{{- range $z := (keys $rawByZone | sortAlpha) -}}
{{- $zt := trim (toString $z) -}}
{{- if not (regexMatch "^[a-z]+-[a-z]+[0-9]+-([a-z]|ai[0-9]+[a-z])$" $zt) -}}
{{- fail (printf "gcs.bucketsByZone contains invalid GCE zone key %q (expected format like \"us-central1-a\" or \"us-central1-ai1a\")" $zt) -}}
{{- end -}}
{{- $reg := regexReplaceAll "-[^-]+$" $zt "" -}}
{{- if eq $firstRegion "" -}}
{{- $firstRegion = $reg -}}
{{- $firstZone = $zt -}}
{{- else if ne $reg $firstRegion -}}
{{- fail (printf "gcs.bucketsByZone must only contain zones from a single GCE region (got %q in %q and %q in %q; list only this cluster's zones in gcs.bucketsByZone and use gcs.allowedBuckets for peer regions)" $firstZone $firstRegion $zt $reg) -}}
{{- end -}}
{{- $rawVal := index $rawByZone $z -}}
{{- if or (kindIs "invalid" $rawVal) (not (kindIs "string" $rawVal)) -}}
{{- fail (printf "gcs.bucketsByZone[%q] must be a non-empty GCS bucket name string" $zt) -}}
{{- end -}}
{{- $bt := trim $rawVal -}}
{{- $_ := include "gke-hibernaut.validateBucketName" (dict "field" (printf "gcs.bucketsByZone[%q]" $zt) "bucket" $bt) -}}
{{- $_ := set $byZoneVals $bt true -}}
{{- end -}}
{{- end -}}
{{- $byQueueVals := dict -}}
{{- if and (hasKey $gcs "bucketsByQueue") (not (kindIs "invalid" (index $gcs "bucketsByQueue"))) -}}
{{- $rawByQueue := index $gcs "bucketsByQueue" -}}
{{- if not (kindIs "map" $rawByQueue) -}}
{{- fail (printf "gcs.bucketsByQueue must be a map of LocalQueue (or namespace/queue) to GCS bucket name, got %s" (kindOf $rawByQueue)) -}}
{{- end -}}
{{- range $q := (keys $rawByQueue | sortAlpha) -}}
{{- $qs := toString $q -}}
{{- if or (eq $qs "") (ne $qs (trim $qs)) -}}
{{- fail (printf "gcs.bucketsByQueue contains invalid queue key %q (must be a non-empty LocalQueue name or namespace/queue without whitespace)" $qs) -}}
{{- end -}}
{{- $parts := splitList "/" $qs -}}
{{- if gt (len $parts) 2 -}}
{{- fail (printf "gcs.bucketsByQueue contains invalid queue key %q (expected LocalQueue name or namespace/queue)" $qs) -}}
{{- end -}}
{{- $qName := index $parts 0 -}}
{{- if eq (len $parts) 2 -}}
{{- $qNS := index $parts 0 -}}
{{- $qName = index $parts 1 -}}
{{- if or (eq $qNS "") (gt (len $qNS) 63) (not (regexMatch "^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$" $qNS)) -}}
{{- fail (printf "gcs.bucketsByQueue contains invalid namespace %q in queue key %q (must be a lowercase RFC 1123 DNS label <= 63 chars)" $qNS $qs) -}}
{{- end -}}
{{- end -}}
{{- if or (eq $qName "") (gt (len $qName) 253) (not (regexMatch "^[a-z0-9]([a-z0-9-]*[a-z0-9])?(\\.[a-z0-9]([a-z0-9-]*[a-z0-9])?)*$" $qName)) -}}
{{- fail (printf "gcs.bucketsByQueue contains invalid LocalQueue name %q in queue key %q (must be a lowercase RFC 1123 DNS subdomain <= 253 chars)" $qName $qs) -}}
{{- end -}}
{{- range $lbl := splitList "." $qName -}}
{{- if or (lt (len $lbl) 1) (gt (len $lbl) 63) -}}
{{- fail (printf "gcs.bucketsByQueue contains invalid LocalQueue name %q in queue key %q (each dot-separated label must be 1 to 63 chars)" $qName $qs) -}}
{{- end -}}
{{- end -}}
{{- $rawVal := index $rawByQueue $q -}}
{{- if or (kindIs "invalid" $rawVal) (not (kindIs "string" $rawVal)) -}}
{{- fail (printf "gcs.bucketsByQueue[%q] must be a non-empty GCS bucket name string" $qs) -}}
{{- end -}}
{{- $bt := trim $rawVal -}}
{{- $_ := include "gke-hibernaut.validateBucketName" (dict "field" (printf "gcs.bucketsByQueue[%q]" $qs) "bucket" $bt) -}}
{{- $_ := set $byQueueVals $bt true -}}
{{- end -}}
{{- end -}}
{{- $retiredSet := dict -}}
{{- if and (hasKey $gcs "retiredBuckets") (not (kindIs "invalid" (index $gcs "retiredBuckets"))) -}}
{{- $rawRetired := index $gcs "retiredBuckets" -}}
{{- if kindIs "slice" $rawRetired -}}
{{- range $item := $rawRetired -}}
{{- if or (kindIs "invalid" $item) (not (kindIs "string" $item)) -}}
{{- fail (printf "gcs.retiredBuckets entries must be GCS bucket name strings, got %s" (kindOf $item)) -}}
{{- end -}}
{{- $bt := trim $item -}}
{{- $_ := include "gke-hibernaut.validateBucketName" (dict "field" "gcs.retiredBuckets" "bucket" $bt) -}}
{{- $_ := set $retiredSet $bt true -}}
{{- end -}}
{{- else if kindIs "string" $rawRetired -}}
{{- if ne (trim $rawRetired) "" -}}
{{- range $item := (splitList "," $rawRetired) -}}
{{- $bt := trim $item -}}
{{- $_ := include "gke-hibernaut.validateBucketName" (dict "field" "gcs.retiredBuckets" "bucket" $bt) -}}
{{- $_ := set $retiredSet $bt true -}}
{{- end -}}
{{- end -}}
{{- else -}}
{{- fail (printf "gcs.retiredBuckets must be a list of GCS bucket names, got %s" (kindOf $rawRetired)) -}}
{{- end -}}
{{- end -}}
{{- if and (eq $provider "s3") (or (gt (len $byZoneVals) 0) (gt (len $byQueueVals) 0) (gt (len $retiredSet) 0)) -}}
{{- fail "gcs.bucketsByZone, gcs.bucketsByQueue, and gcs.retiredBuckets are only supported when storage.provider=gcs (cannot be set with storage.provider=s3)" -}}
{{- end -}}
{{- $allowedSet := dict -}}
{{- if and (hasKey $gcs "allowedBuckets") (not (kindIs "invalid" (index $gcs "allowedBuckets"))) -}}
{{- $rawAllowed := index $gcs "allowedBuckets" -}}
{{- if kindIs "slice" $rawAllowed -}}
{{- range $item := $rawAllowed -}}
{{- if not (kindIs "invalid" $item) -}}
{{- $bt := trim (toString $item) -}}
{{- if ne $bt "" -}}
{{- $_ := set $allowedSet $bt true -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- else if kindIs "string" $rawAllowed -}}
{{- range $item := (splitList "," $rawAllowed) -}}
{{- $bt := trim $item -}}
{{- if ne $bt "" -}}
{{- $_ := set $allowedSet $bt true -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- range $b := (keys $byZoneVals | sortAlpha) -}}
{{- if hasKey $allowedSet $b -}}
{{- fail (printf "gcs.bucketsByZone bucket %q must be disjoint from gcs.allowedBuckets (allowedBuckets is reserved for read-only peer buckets)" $b) -}}
{{- end -}}
{{- end -}}
{{- range $b := (keys $byQueueVals | sortAlpha) -}}
{{- if hasKey $allowedSet $b -}}
{{- fail (printf "gcs.bucketsByQueue bucket %q must be disjoint from gcs.allowedBuckets (allowedBuckets is reserved for read-only peer buckets)" $b) -}}
{{- end -}}
{{- end -}}
{{- $writableSet := dict -}}
{{- if ne $explicitBucket "" -}}{{- $_ := set $writableSet $explicitBucket true -}}{{- end -}}
{{- if ne $localBucket "" -}}{{- $_ := set $writableSet $localBucket true -}}{{- end -}}
{{- range $b := (keys $byZoneVals | sortAlpha) -}}{{- $_ := set $writableSet $b true -}}{{- end -}}
{{- range $b := (keys $byQueueVals | sortAlpha) -}}{{- $_ := set $writableSet $b true -}}{{- end -}}
{{- range $b := (keys $retiredSet | sortAlpha) -}}
{{- if hasKey $writableSet $b -}}
{{- fail (printf "gcs.retiredBuckets bucket %q must be disjoint from writable buckets (gcs.bucket, gcs.localBucket, gcs.bucketsByZone, gcs.bucketsByQueue)" $b) -}}
{{- end -}}
{{- if hasKey $allowedSet $b -}}
{{- fail (printf "gcs.retiredBuckets bucket %q must be disjoint from gcs.allowedBuckets (allowedBuckets is reserved for read-only peer buckets)" $b) -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{- define "gke-hibernaut.gcsBucketsByZoneEnvValue" -}}
{{- if and (hasKey .Values "gcs") (kindIs "map" .Values.gcs) (hasKey .Values.gcs "bucketsByZone") (kindIs "map" .Values.gcs.bucketsByZone) (gt (len .Values.gcs.bucketsByZone) 0) -}}
{{- $pairs := list -}}
{{- range $z := (keys .Values.gcs.bucketsByZone | sortAlpha) -}}
{{- $pairs = append $pairs (printf "%s=%s" (trim (toString $z)) (trim (toString (index $.Values.gcs.bucketsByZone $z)))) -}}
{{- end -}}
{{- join "," $pairs -}}
{{- end -}}
{{- end -}}

{{- define "gke-hibernaut.gcsBucketsByQueueEnvValue" -}}
{{- if and (hasKey .Values "gcs") (kindIs "map" .Values.gcs) (hasKey .Values.gcs "bucketsByQueue") (kindIs "map" .Values.gcs.bucketsByQueue) (gt (len .Values.gcs.bucketsByQueue) 0) -}}
{{- $pairs := list -}}
{{- range $q := (keys .Values.gcs.bucketsByQueue | sortAlpha) -}}
{{- $pairs = append $pairs (printf "%s=%s" (trim (toString $q)) (trim (toString (index $.Values.gcs.bucketsByQueue $q)))) -}}
{{- end -}}
{{- join "," $pairs -}}
{{- end -}}
{{- end -}}

{{- define "gke-hibernaut.gcsRetiredBucketsEnvValue" -}}
{{- if and (hasKey .Values "gcs") (kindIs "map" .Values.gcs) (hasKey .Values.gcs "retiredBuckets") (not (kindIs "invalid" .Values.gcs.retiredBuckets)) -}}
{{- $raw := .Values.gcs.retiredBuckets -}}
{{- $out := list -}}
{{- $seen := dict -}}
{{- if kindIs "slice" $raw -}}
{{- range $item := $raw -}}
{{- $bt := trim (toString $item) -}}
{{- if and (ne $bt "") (not (hasKey $seen $bt)) -}}
{{- $_ := set $seen $bt true -}}
{{- $out = append $out $bt -}}
{{- end -}}
{{- end -}}
{{- else if kindIs "string" $raw -}}
{{- range $item := (splitList "," $raw) -}}
{{- $bt := trim $item -}}
{{- if and (ne $bt "") (not (hasKey $seen $bt)) -}}
{{- $_ := set $seen $bt true -}}
{{- $out = append $out $bt -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- join "," $out -}}
{{- end -}}
{{- end -}}

{{- define "gke-hibernaut.nvidiaDriverHostPath" -}}
{{- $p := "/home/kubernetes/bin/nvidia" -}}
{{- if and (hasKey .Values "agent") (kindIs "map" .Values.agent) (hasKey .Values.agent "nvidiaDriverHostPath") (not (kindIs "invalid" .Values.agent.nvidiaDriverHostPath)) -}}
{{- $raw := trim (toString .Values.agent.nvidiaDriverHostPath) -}}
{{- if ne $raw "" -}}
{{- $p = $raw -}}
{{- end -}}
{{- end -}}
{{- if or (eq $p "/") (not (regexMatch "^/[A-Za-z0-9._/@:+-]+$" $p)) (contains "/../" (printf "%s/" $p)) -}}
{{- fail (printf "agent.nvidiaDriverHostPath %q must be an absolute normalized host path (for example \"/home/kubernetes/bin/nvidia\")" $p) -}}
{{- end -}}
{{- $p -}}
{{- end -}}

{{- define "gke-hibernaut.cpuAgentSkipReason" -}}
{{- if not (include "gke-hibernaut.bool" .Values.agent.gpuNodesOnly) -}}
gpuNodesOnly
{{- else if and (hasKey .Values "agent") (kindIs "map" .Values.agent) (hasKey .Values.agent "nodeSelector") (kindIs "map" .Values.agent.nodeSelector) (hasKey .Values.agent.nodeSelector "hibernaut-enabled") -}}
{{- $val := index .Values.agent.nodeSelector "hibernaut-enabled" -}}
{{- if and (not (kindIs "invalid" $val)) (ne (toString $val) "true") -}}
nodeSelectorConflict
{{- end -}}
{{- end -}}
{{- end -}}

{{- define "gke-hibernaut.cpuAgentEnabled" -}}
{{- if eq (include "gke-hibernaut.cpuAgentSkipReason" .) "" -}}true{{- end -}}
{{- end -}}

{{- define "gke-hibernaut.effectiveCPUSelectorJSON" -}}
{{- if (include "gke-hibernaut.cpuAgentEnabled" .) -}}
{{- $sel := dict "hibernaut-enabled" "true" -}}
{{- if and (hasKey .Values "agent") (kindIs "map" .Values.agent) (hasKey .Values.agent "nodeSelector") (kindIs "map" .Values.agent.nodeSelector) -}}
{{- range $k, $v := .Values.agent.nodeSelector -}}
{{- if not (kindIs "invalid" $v) -}}
{{- $_ := set $sel $k ($v | toString) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- $_ := set $sel "hibernaut-enabled" "true" -}}
{{- toJson $sel -}}
{{- end -}}
{{- end -}}

{{- define "gke-hibernaut.effectiveCPUSelectorYAML" -}}
{{- $raw := include "gke-hibernaut.effectiveCPUSelectorJSON" . -}}
{{- if $raw -}}
{{- $sel := fromJson $raw -}}
{{- range $idx, $k := (keys $sel | sortAlpha) -}}
{{- if gt $idx 0 }}{{"\n"}}{{- end -}}
{{ $k }}: {{ index $sel $k | toString | quote }}
{{- end -}}
{{- end -}}
{{- end -}}

{{- define "gke-hibernaut.validateMaxFallbackSnapshots" -}}
{{- if not (kindIs "invalid" .) -}}
{{- $raw := trim (toString .) -}}
{{- if not (or (eq $raw "0") (eq $raw "1")) -}}
{{- fail (printf "controller.maxFallbackSnapshots %q must be 0 or 1" $raw) -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{- /* Go time.ParseDuration syntax without a sign: decimal (optionally fractional) numbers with ns, us, ms, s, m, or h units. */ -}}
{{- define "gke-hibernaut.durationRegex" -}}^(([0-9]+(\.[0-9]*)?|\.[0-9]+)(ns|us|ms|s|m|h))+${{- end -}}

{{- define "gke-hibernaut.parseDurationMs" -}}
{{- $raw := trim (toString .) -}}
{{- if not (regexMatch (include "gke-hibernaut.durationRegex" .) $raw) -}}
{{- fail (printf "duration %q must be a valid Go duration (for example \"45s\", \"1.5h\", or \"1h30m\")" $raw) -}}
{{- end -}}
{{- $unitMs := dict "ns" 0.000001 "us" 0.001 "ms" 1.0 "s" 1000.0 "m" 60000.0 "h" 3600000.0 -}}
{{- $totalMs := 0.0 -}}
{{- range $part := (regexFindAll "([0-9]+(\\.[0-9]*)?|\\.[0-9]+)(ns|us|ms|s|m|h)" $raw -1) -}}
{{- $unit := regexFind "(ns|us|ms|s|m|h)$" $part -}}
{{- $numStr := trimSuffix $unit $part -}}
{{- $intPart := index (splitList "." $numStr) 0 -}}
{{- $val := float64 $numStr -}}
{{- $valStr := lower (toString $val) -}}
{{- if or (contains "inf" $valStr) (contains "nan" $valStr) (and (eq $val 0.0) (regexMatch "[1-9]" $intPart)) -}}
{{- fail (printf "duration %q exceeds Go time.Duration maximum (9223372036854.775ms)" $raw) -}}
{{- end -}}
{{- $totalMs = addf $totalMs (mulf $val (get $unitMs $unit)) -}}
{{- $totStr := lower (toString $totalMs) -}}
{{- if or (contains "inf" $totStr) (contains "nan" $totStr) (gt $totalMs 9223372036854.775) -}}
{{- fail (printf "duration %q exceeds Go time.Duration maximum (9223372036854.775ms)" $raw) -}}
{{- end -}}
{{- end -}}
{{- printf "%.6f" $totalMs -}}
{{- end -}}

{{- define "gke-hibernaut.validateDefaultCrossClusterStockoutEvictAfter" -}}
{{- if not (kindIs "invalid" .) -}}
{{- if kindIs "bool" . -}}
{{- if . -}}
{{- fail "controller.defaultCrossClusterStockoutEvictAfter must not be true (use a non-negative Go duration like \"10m\", or 0 / \"0\" / false / \"off\" / \"disabled\" / \"none\" to disable)" -}}
{{- end -}}
{{- else if or (kindIs "int" .) (kindIs "int64" .) -}}
{{- if ne (int64 .) 0 -}}
{{- fail (printf "controller.defaultCrossClusterStockoutEvictAfter %q must be 0 or a valid non-negative Go duration (for example \"10m\")" (toString .)) -}}
{{- end -}}
{{- else if kindIs "float64" . -}}
{{- $s := lower (trim (toString .)) -}}
{{- if or (contains "inf" $s) (contains "nan" $s) (ne . 0.0) -}}
{{- fail (printf "controller.defaultCrossClusterStockoutEvictAfter %q must be 0 or a valid non-negative Go duration (for example \"10m\")" (toString .)) -}}
{{- end -}}
{{- else if kindIs "string" . -}}
{{- $raw := trim . -}}
{{- $low := lower $raw -}}
{{- if and (ne $raw "") (ne $raw "0") (ne $low "0s") (ne $low "false") (ne $low "off") (ne $low "disabled") (ne $low "none") -}}
{{- $_ := include "gke-hibernaut.parseDurationMs" $raw -}}
{{- end -}}
{{- else -}}
{{- fail (printf "controller.defaultCrossClusterStockoutEvictAfter (%v) must be a valid non-negative Go duration or disable token (0, false, off, disabled, none)" .) -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{- define "gke-hibernaut.validateFailedSnapshotTTLHours" -}}
{{- if not (kindIs "invalid" .) -}}
{{- if or (kindIs "int" .) (kindIs "int64" .) -}}
{{- if or (lt (int64 .) 0) (gt (float64 .) 2562047.78) -}}
{{- fail (printf "controller.failedSnapshotTTLHours %q must be a non-negative number of hours (<= 2562047.78) or non-negative Go duration" (toString .)) -}}
{{- end -}}
{{- else if kindIs "float64" . -}}
{{- $s := lower (trim (toString .)) -}}
{{- if or (contains "inf" $s) (contains "nan" $s) (lt . 0.0) (gt . 2562047.78) -}}
{{- fail (printf "controller.failedSnapshotTTLHours %q must be a non-negative finite number of hours (<= 2562047.78) or non-negative Go duration" (toString .)) -}}
{{- end -}}
{{- else if kindIs "string" . -}}
{{- $raw := trim . -}}
{{- if ne $raw "" -}}
{{- if regexMatch "^([0-9]+(\\.[0-9]*)?|\\.[0-9]+)([eE][+-]?[0-9]+)?$" $raw -}}
{{- $mantissa := index (regexSplit "[eE]" $raw -1) 0 -}}
{{- $intPart := index (splitList "." $mantissa) 0 -}}
{{- $f := float64 $raw -}}
{{- $fs := lower (toString $f) -}}
{{- $overflowedZero := and (eq $f 0.0) (regexMatch "[1-9]" $mantissa) (not (regexMatch "[eE]-" $raw)) (or (regexMatch "[eE]" $raw) (regexMatch "[1-9]" $intPart)) -}}
{{- if or (contains "inf" $fs) (contains "nan" $fs) (lt $f 0.0) (gt $f 2562047.78) $overflowedZero -}}
{{- fail (printf "controller.failedSnapshotTTLHours %q must be a non-negative finite number of hours (<= 2562047.78)" $raw) -}}
{{- end -}}
{{- else if regexMatch (include "gke-hibernaut.durationRegex" .) $raw -}}
{{- $_ := include "gke-hibernaut.parseDurationMs" $raw -}}
{{- else -}}
{{- fail (printf "controller.failedSnapshotTTLHours %q must be a non-negative number of hours or valid non-negative Go duration (for example 24, 0.5, \"0s\", or \"2h\")" $raw) -}}
{{- end -}}
{{- end -}}
{{- else -}}
{{- fail (printf "controller.failedSnapshotTTLHours (%v) must be a non-negative number of hours or valid non-negative Go duration" .) -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{- define "gke-hibernaut.validateMaxSnapshotAge" -}}
{{- if not (kindIs "invalid" .) -}}
{{- $raw := trim (toString .) -}}
{{- if and (ne $raw "") (ne $raw "0") -}}
{{- $ms := float64 (include "gke-hibernaut.parseDurationMs" $raw) -}}
{{- if and (gt $ms 0.0) (lt $ms 60000.0) -}}
{{- fail (printf "controller.maxSnapshotAge %q must be empty or \"0\" (unlimited) or a Go duration >= 1m (for example \"4h\" or \"1.5h\")" $raw) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{- define "gke-hibernaut.validateSuspendedPodRetentionSeconds" -}}
{{- if not (kindIs "invalid" .) -}}
{{- if or (kindIs "int" .) (kindIs "int64" .) -}}
{{- if le (int64 .) 0 -}}
{{- fail (printf "controller.suspendedPodRetentionSeconds %q must be a positive integer > 0 (seconds)" (toString .)) -}}
{{- end -}}
{{- else if kindIs "float64" . -}}
{{- if or (ne (floor .) .) (le . 0.0) (gt . 9007199254740991.0) -}}
{{- fail (printf "controller.suspendedPodRetentionSeconds %q must be a positive integer > 0 (seconds)" (toString .)) -}}
{{- end -}}
{{- else if kindIs "string" . -}}
{{- $raw := trim . -}}
{{- if not (regexMatch "^[0-9]+$" $raw) -}}
{{- fail (printf "controller.suspendedPodRetentionSeconds %q must be a positive integer > 0 (seconds)" $raw) -}}
{{- end -}}
{{- if le (int64 $raw) 0 -}}
{{- fail (printf "controller.suspendedPodRetentionSeconds %q must be a positive integer > 0 (seconds)" $raw) -}}
{{- end -}}
{{- else -}}
{{- fail (printf "controller.suspendedPodRetentionSeconds (%v) must be a positive integer > 0 (seconds)" .) -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{- define "gke-hibernaut.effectiveSuspendedPodRetentionSeconds" -}}
{{- if kindIs "invalid" . -}}86400
{{- else if or (kindIs "int" .) (kindIs "int64" .) -}}{{ printf "%d" (int64 .) }}
{{- else if kindIs "float64" . -}}{{ printf "%.0f" . }}
{{- else -}}{{ printf "%d" (int64 (trim (toString .))) }}
{{- end -}}
{{- end -}}

{{- define "gke-hibernaut.validateFlexStartRecycleLeadSeconds" -}}
{{- if not (kindIs "invalid" .) -}}
{{- if or (kindIs "int" .) (kindIs "int64" .) -}}
{{- if or (lt (int64 .) 0) (gt (int64 .) 604800) -}}
{{- fail (printf "computeClasses.flexStartRecycleLeadSeconds %q must be an integer between 0 and 604800 (seconds; 0 disables)" (toString .)) -}}
{{- end -}}
{{- else if kindIs "float64" . -}}
{{- if or (ne (floor .) .) (lt . 0.0) (gt . 604800.0) -}}
{{- fail (printf "computeClasses.flexStartRecycleLeadSeconds %q must be an integer between 0 and 604800 (seconds; 0 disables)" (toString .)) -}}
{{- end -}}
{{- else if kindIs "string" . -}}
{{- $raw := trim . -}}
{{- if or (not (regexMatch "^[0-9]+$" $raw)) (gt (float64 $raw) 604800.0) -}}
{{- fail (printf "computeClasses.flexStartRecycleLeadSeconds %q must be an integer between 0 and 604800 (seconds; 0 disables)" $raw) -}}
{{- end -}}
{{- else -}}
{{- fail (printf "computeClasses.flexStartRecycleLeadSeconds (%v) must be an integer between 0 and 604800 (seconds; 0 disables)" .) -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{- define "gke-hibernaut.effectiveFlexStartRecycleLeadSeconds" -}}
{{- if kindIs "invalid" . -}}3600
{{- else if or (kindIs "int" .) (kindIs "int64" .) -}}{{ printf "%d" (int64 .) }}
{{- else if kindIs "float64" . -}}{{ printf "%.0f" . }}
{{- else -}}{{- $norm := regexReplaceAll "^0+" (trim (toString .)) "" -}}{{ if eq $norm "" }}0{{ else }}{{ $norm }}{{ end }}
{{- end -}}
{{- end -}}

{{- define "gke-hibernaut.effectiveStockoutHoldDuration" -}}
{{- if kindIs "invalid" . -}}45s{{- else -}}{{ trim (toString .) }}{{- end -}}
{{- end -}}

{{- define "gke-hibernaut.effectiveStockoutMaxHoldDurationRaw" -}}
{{- if kindIs "invalid" . -}}15m{{- else -}}{{ trim (toString .) }}{{- end -}}
{{- end -}}

{{- define "gke-hibernaut.validateStockoutHoldDuration" -}}
{{- if not (kindIs "invalid" .) -}}
{{- $raw := trim (toString .) -}}
{{- if not (regexMatch (include "gke-hibernaut.durationRegex" .) $raw) -}}
{{- fail (printf "controller.multiKueueStockoutHold.holdDuration %q must be a positive Go duration between 5s and 60m (for example \"45s\" or \"15m\")" $raw) -}}
{{- end -}}
{{- $totalMs := float64 (include "gke-hibernaut.parseDurationMs" $raw) -}}
{{- if or (lt $totalMs 5000.0) (gt $totalMs 3600000.0) -}}
{{- fail (printf "controller.multiKueueStockoutHold.holdDuration %q must be between 5s and 60m (5000ms..3600000ms)" $raw) -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{- define "gke-hibernaut.validateStockoutMaxHoldDuration" -}}
{{- if not (kindIs "invalid" .max) -}}
{{- $maxRaw := trim (toString .max) -}}
{{- if not (regexMatch (include "gke-hibernaut.durationRegex" .) $maxRaw) -}}
{{- fail (printf "controller.multiKueueStockoutHold.maxHoldDuration %q must be a positive Go duration between 5s and 60m" $maxRaw) -}}
{{- end -}}
{{- $maxMs := float64 (include "gke-hibernaut.parseDurationMs" $maxRaw) -}}
{{- if or (lt $maxMs 5000.0) (gt $maxMs 3600000.0) -}}
{{- fail (printf "controller.multiKueueStockoutHold.maxHoldDuration %q must be between 5s and 60m (5000ms..3600000ms)" $maxRaw) -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{- define "gke-hibernaut.effectiveStockoutMaxHoldDuration" -}}
{{- $baseRaw := include "gke-hibernaut.effectiveStockoutHoldDuration" .base -}}
{{- $maxRaw := include "gke-hibernaut.effectiveStockoutMaxHoldDurationRaw" .max -}}
{{- $baseMs := float64 (include "gke-hibernaut.parseDurationMs" $baseRaw) -}}
{{- $maxMs := float64 (include "gke-hibernaut.parseDurationMs" $maxRaw) -}}
{{- if lt $maxMs $baseMs -}}
{{- $baseRaw -}}
{{- else -}}
{{- $maxRaw -}}
{{- end -}}
{{- end -}}

{{- define "gke-hibernaut.validateStockoutBackoffFactor" -}}
{{- if not (kindIs "invalid" .) -}}
{{- $raw := trim (toString .) -}}
{{- if not (regexMatch "^[0-9]+(\\.[0-9]+)?$" $raw) -}}
{{- fail (printf "controller.multiKueueStockoutHold.backoffFactor %q must be a number >= 1.0" $raw) -}}
{{- end -}}
{{- if lt (float64 $raw) 1.0 -}}
{{- fail (printf "controller.multiKueueStockoutHold.backoffFactor %q must be >= 1.0" $raw) -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{- define "gke-hibernaut.image" -}}
{{- $repo := required "image.repository is required (for example: --set image.repository=us-central1-docker.pkg.dev/my-project/gke-hibernaut/gke-hibernaut)" (.Values.image.repository | default "" | trim) -}}
{{- $tag := .Values.image.tag | default .Chart.AppVersion -}}
{{- $digest := trim (.Values.image.digest | default "") -}}
{{- $allowTagOnly := include "gke-hibernaut.boolOrDefault" (dict "map" .Values.image "key" "allowTagOnly" "default" false) -}}
{{- if $digest -}}
{{- if not (hasPrefix "sha256:" $digest) -}}
{{- $digest = printf "sha256:%s" $digest -}}
{{- end -}}
{{- if not (regexMatch "^sha256:[0-9a-f]{64}$" $digest) -}}
{{- fail (printf "image.digest %q must be a 64-character lowercase hex digest (sha256:<64-hex>)" $digest) -}}
{{- end -}}
{{- printf "%s:%s@%s" $repo $tag $digest -}}
{{- else if $allowTagOnly -}}
{{- printf "%s:%s" $repo $tag -}}
{{- else -}}
{{- fail "image.digest is required (for example: --set image.digest=sha256:<64-hex>), or set --set image.allowTagOnly=true to deploy by tag without a digest" -}}
{{- end -}}
{{- end -}}

{{- define "gke-hibernaut.computeClassDoc" -}}
{{- if .docSep -}}
---
{{ end -}}
apiVersion: cloud.google.com/v1
kind: ComputeClass
metadata:
  name: {{ .name }}
  labels:
    {{- include "gke-hibernaut.labels" .root | nindent 4 }}
spec:
  nodePoolAutoCreation:
    enabled: true
  nodePoolConfig:
    imageType: {{ .cc.imageType }}
    {{- if gt (len .nodeLabels) 0 }}
    nodeLabels:
      {{- range $k := (keys .nodeLabels | sortAlpha) }}
      {{ $k | quote }}: {{ index $.nodeLabels $k | toString | quote }}
      {{- end }}
    {{- end }}
    {{- if .enableGvnic }}
    gvnic:
      enabled: true
    {{- end }}
    {{- if .enableImageStreaming }}
    imageStreaming:
      enabled: true
    {{- end }}
  {{- $allSpot := and (has "spot" .modes) (not (has "flex" .modes)) -}}
  {{- $mixedSpotFlex := and (has "spot" .modes) (has "flex" .modes) -}}
  {{- if or $allSpot .zones }}
  priorityDefaults:
    {{- if $allSpot }}
    nodeSystemConfig:
      kubeletConfig:
        shutdownGracePeriodSeconds: {{ .graceTotal }}
        shutdownGracePeriodCriticalPodsSeconds: {{ .graceCrit }}
    {{- end }}
    {{- if .zones }}
    location:
      zones:
        {{- toYaml .zones | nindent 8 }}
    {{- end }}
  {{- end }}
  priorities:
  {{- range $mode := .modes }}
  {{- range $shape := $.cc.shapes }}
  {{- $shapeSecondaryDisks := $.secondaryBootDisks -}}
  {{- if hasKey $shape "secondaryBootDisks" -}}
  {{- $shapeSecondaryDisks = $shape.secondaryBootDisks -}}
  {{- end -}}
  {{- $useShapeLSSD := false -}}
  {{- if and $shape.localSSDCount (or (and $shape.bundledLSSD $.enableBundledLSSD) (and (not $shape.bundledLSSD) $.enableOptionalLSSD)) -}}
  {{- $useShapeLSSD = true -}}
  {{- end }}
  - machineType: {{ $shape.machineType }}
    {{- if eq $mode "spot" }}
    spot: true
    {{- if $mixedSpotFlex }}
    nodeSystemConfig:
      kubeletConfig:
        shutdownGracePeriodSeconds: {{ $.graceTotal }}
        shutdownGracePeriodCriticalPodsSeconds: {{ $.graceCrit }}
    {{- end }}
    {{- else }}
    spot: false
    flexStart:
      enabled: true
      {{- if gt (int64 $.flexStartRecycleLeadSeconds) 0 }}
      nodeRecycling:
        leadTimeSeconds: {{ $.flexStartRecycleLeadSeconds }}
      {{- end }}
    {{- end }}
    gpu:
      type: {{ $.cc.gpuType }}
      count: {{ $shape.count }}
      driverVersion: {{ $.driverVersion }}
    storage:
      bootDiskType: {{ $.cc.diskType }}
      bootDiskSize: 500
      {{- if $useShapeLSSD }}
      localSSDCount: {{ $shape.localSSDCount }}
      {{- end }}
      {{- if $shapeSecondaryDisks }}
      secondaryBootDisks:
      {{- range $disk := $shapeSecondaryDisks }}
      {{- $diskImg := coalesce $disk.diskImageName $disk.diskImage }}
      - diskImageName: {{ required "secondaryBootDisks[].diskImageName is required" $diskImg | quote }}
        {{- if $disk.project }}
        project: {{ $disk.project | quote }}
        {{- end }}
        mode: {{ $disk.mode | default "CONTAINER_IMAGE_CACHE" | quote }}
      {{- end }}
      {{- end }}
  {{- end }}
  {{- end }}
  whenUnsatisfiable: DoNotScaleUp
{{- end -}}

{{- define "gke-hibernaut.validateExtraEnv" -}}
{{- $scope := .scope -}}
{{- $reserved := list
  "POD_NAMESPACE"
  "POD_NAME"
  "POD_SERVICE_ACCOUNT"
  "NODE_NAME"
  "HIBERNAUT_INIT_IMAGE"
  "HIBERNAUT_AGENT_SA"
  "HIBERNAUT_AGENT_NODE_SELECTOR"
  "HIBERNAUT_CPU_AGENT_NODE_SELECTOR"
  "HIBERNAUT_ALLOWED_RUNTIME_CLASSES"
  "HIBERNAUT_EXTRA_RUNTIME_CLASSES"
  "HIBERNAUT_NODE_CLASS"
  "HIBERNAUT_ORPHAN_SWEEP_GRACE"
  "HIBERNAUT_FAILED_SNAPSHOT_TTL_HOURS"
  "HIBERNAUT_REGIONAL_EGRESS_BUDGET_GBPS"
  "HIBERNAUT_ESTIMATED_NODE_RESTORE_GBPS"
  "HIBERNAUT_DEFAULT_CROSS_CLUSTER_STOCKOUT_EVICT_AFTER"
  "HIBERNAUT_MULTIKUEUE_STOCKOUT_HOLD_ENABLED"
  "HIBERNAUT_MULTIKUEUE_STOCKOUT_HOLD_DURATION"
  "HIBERNAUT_MULTIKUEUE_STOCKOUT_MAX_HOLD_DURATION"
  "HIBERNAUT_MULTIKUEUE_STOCKOUT_BACKOFF_FACTOR"
  "HIBERNAUT_DEFAULT_MAX_FALLBACK_SNAPSHOTS"
  "HIBERNAUT_DEFAULT_MAX_SNAPSHOT_AGE"
  "HIBERNAUT_SUSPENDED_POD_RETENTION_SECONDS"
  "HIBERNAUT_STORAGE_PROVIDER"
  "S3_BUCKET"
  "S3_REGION"
  "S3_ENDPOINT"
  "S3_FORCE_PATH_STYLE"
  "S3_ALLOW_INSECURE_HTTP"
  "S3_ALLOWED_BUCKETS"
  "AWS_ACCESS_KEY_ID"
  "AWS_SECRET_ACCESS_KEY"
  "AWS_SESSION_TOKEN"
  "GCS_PROTOCOL"
  "HIBERNAUT_CUINTERPOSE_CARRIERS_FOR_ALL"
  "HIBERNAUT_MULTI_NODE_ENABLED"
  "HIBERNAUT_MULTI_NODE_RAY_ENABLED"
  "HIBERNAUT_MULTI_NODE_VIP_CIDR"
  "HIBERNAUT_MULTI_NODE_CONNTRACK_PRIMER"
  "HIBERNAUT_MULTI_NODE_RESTORE_MSS_FIX"
  "HIBERNAUT_MULTI_NODE_RESTORE_BARRIER_TIMEOUT"
  "HIBERNAUT_MULTI_NODE_HOLD_POLICY"
  "ENABLE_CAPACITY_ADVISOR"
  "WEBHOOK_NAME"
  "WEBHOOK_SERVICE_NAME"
  "CONTROLLER_SERVICE_URL"
  "RUNTIME_TYPE"
  "RUNTIME_SOCKET"
  "GCS_BUCKET"
  "GCS_STATE_BUCKET_EXPLICIT"
  "GCS_LOCAL_BUCKET"
  "GCS_ALLOWED_BUCKETS"
  "GCS_BUCKETS_BY_ZONE"
  "GCS_BUCKETS_BY_QUEUE"
  "HIBERNAUT_GCS_BUCKETS_BY_QUEUE"
  "GCS_RETIRED_BUCKETS"
  "GCS_PREFIX"
  "GCS_NAMESPACE_ISOLATION"
  "GCS_REQUIRE_SIGNED_MANIFESTS"
  "GCS_CHUNK_SIZE_MIB"
  "GCS_HTTP_TRANSPORTS"
  "GCS_TCP_BUFFER_MIB"
  "GCS_UPLOAD_CONCURRENCY"
  "GCS_DOWNLOAD_CONCURRENCY"
  "GCS_MAX_COMPRESSED_INFLIGHT_MIB"
  "GCS_ENDPOINT"
  "GCE_ACCESS_TOKEN"
  "HIBERNAUT_MANIFEST_HMAC_SECRET_NAME"
  "HIBERNAUT_MANIFEST_HMAC_SECRET_KEY"
  "HIBERNAUT_MANIFEST_HMAC_KEY"
  "HIBERNAUT_MANIFEST_HMAC_PREVIOUS_KEY"
  "HIBERNAUT_PREVIOUS_MANIFEST_HMAC_KEY"
  "HIBERNAUT_PRESTOP_HMAC_KEY"
  "HIBERNAUT_PREVIOUS_PRESTOP_HMAC_KEY"
  "HIBERNAUT_SA_TOKEN_PATH"
  "HIBERNAUT_ALLOW_LEGACY_AGENT_SA"
  "HIBERNAUT_LIVE_CHUNK_TAILING"
  "HIBERNAUT_PRESTAGE_ON_SCHEDULE"
  "HIBERNAUT_CRIU_AUTO_DEDUP"
  "HIBERNAUT_RELAX_MEMCG_ON_EVACUATE"
  "HIBERNAUT_MIN_HOST_AVAILABLE_MIB"
  "HIBERNAUT_MAX_RESTORE_ATTEMPTS_PER_SNAPSHOT"
  "HIBERNAUT_SPOT_CAPTURE_TIMEOUT_SECONDS"
  "HIBERNAUT_RESTORE_TIMEOUT_SECONDS"
  "HIBERNAUT_RESTORE_TIMEOUT_STRICT"
  "HIBERNAUT_DEFER_SOURCE_KILL"
  "HIBERNAUT_PAUSE_NVML_COLLECTORS"
  "HIBERNAUT_CUDA_CHECKPOINT_CONCURRENCY"
  "HIBERNAUT_GO_MEMLIMIT_MIB"
  "HIBERNAUT_NODE_MEMORY_BUDGET_MIB"
  "HIBERNAUT_AUTO_PATCH_KUBELET"
  "HIBERNAUT_TMPFS_HUGEPAGES"
  "TMPFS_HUGE_MODE"
  "TMPFS_SIZE_PERCENT"
  "HIBERNAUT_EPHEMERAL_STAGING_DIR"
  "HIBERNAUT_CAPTURE_SPILLOVER_DIR"
  "HIBERNAUT_REQUIRE_MANIFEST_HMAC"
  "HIBERNAUT_CHUNK_SHA256"
  "HIBERNAUT_USE_LOCAL_BUCKET"
  "HIBERNAUT_ENABLE_POD_SLICE_CGROUP_STAGE"
  "CRIU_LIBS_DIR"
  "CUDA_CHECKPOINT_JOB_FILE"
  "GOMEMLIMIT"
  "GCS_CONCURRENCY"
  "HIBERNAUT_ENABLE_TEST_FAULT_ANNOTATIONS"
  "METRICS_ADDR"
  "METRICS_BIND_ALL"
  "GCP_REQUIRE_WORKLOAD_IDENTITY"
  "GCP_ALLOW_METADATA_FALLBACK"
  "GCP_SERVICE_ACCOUNT"
  "GCP_WORKLOAD_IDENTITY_POOL"
  "GCP_WORKLOAD_IDENTITY_PROVIDER"
  "GCP_KSA_TOKEN_FILE"
  "KUBE_API_SERVER_URL"
  "KUBERNETES_SERVICE_HOST"
  "KUBERNETES_SERVICE_PORT"
  "SSL_CERT_FILE"
  "SSL_CERT_DIR"
  "HTTPS_PROXY"
  "HTTP_PROXY"
  "NO_PROXY"
  "https_proxy"
  "http_proxy"
  "no_proxy"
  "GODEBUG"
  "LD_LIBRARY_PATH"
  "PATH"
  "LD_PRELOAD"
  "LD_AUDIT"
  "GLIBC_TUNABLES"
-}}
{{- $seen := dict -}}
{{- range $item := (.extraEnv | default list) -}}
{{- $envName := trim (toString (index $item "name" | default "")) -}}
{{- if eq $envName "" -}}
{{- fail (printf "%s.extraEnv entries must specify a non-empty name" $scope) -}}
{{- end -}}
{{- if hasKey $seen $envName -}}
{{- fail (printf "%s.extraEnv contains duplicate environment variable name %q (invalid under Kubernetes Server-Side Apply)" $scope $envName) -}}
{{- end -}}
{{- $_ := set $seen $envName true -}}
{{- if has $envName $reserved -}}
{{- fail (printf "%s.extraEnv must not set reserved chart-managed, proxy, or security-sensitive environment variable %q" $scope $envName) -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{- define "gke-hibernaut.allowedRuntimeClassesEnvValue" -}}
{{- $raw := .Values.controller.allowedRuntimeClasses -}}
{{- if not (kindIs "invalid" $raw) -}}
{{- if not (kindIs "slice" $raw) -}}
{{- fail "controller.allowedRuntimeClasses must be a list of non-empty runtimeClassName strings" -}}
{{- end -}}
{{- $seen := dict -}}
{{- $out := list -}}
{{- range $item := $raw -}}
{{- $val := trim (toString $item) -}}
{{- if eq $val "" -}}
{{- fail "controller.allowedRuntimeClasses entries must be non-empty strings" -}}
{{- end -}}
{{- if not (hasKey $seen $val) -}}
{{- $_ := set $seen $val true -}}
{{- $out = append $out $val -}}
{{- end -}}
{{- end -}}
{{- if gt (len $out) 0 -}}
{{- join "," $out -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{- define "gke-hibernaut.multiNode" -}}
{{- if and .Values.multiNode (eq (lower (trim (toString (.Values.multiNode.enabled | default false)))) "true") -}}
true
{{- end -}}
{{- end -}}

{{- define "gke-hibernaut.multiNodeRay" -}}
{{- if and (include "gke-hibernaut.multiNode" .) (kindIs "map" .Values.multiNode) (hasKey .Values.multiNode "ray") -}}
{{- $ray := index .Values.multiNode "ray" -}}
{{- if and (kindIs "map" $ray) (hasKey $ray "enabled") (eq (lower (trim (toString (index $ray "enabled")))) "true") -}}
true
{{- end -}}
{{- end -}}
{{- end -}}

{{- define "gke-hibernaut.multiNodeVIPCIDR" -}}
{{- $cidr := "198.18.0.0/24" -}}
{{- if and .Values.multiNode .Values.multiNode.vipCIDR (ne (trim (toString .Values.multiNode.vipCIDR)) "") -}}
{{- $cidr = trim (toString .Values.multiNode.vipCIDR) -}}
{{- end -}}
{{- if not (regexMatch "^((25[0-5]|2[0-4][0-9]|1[0-9]{2}|[1-9]?[0-9])\\.){3}(25[0-5]|2[0-4][0-9]|1[0-9]{2}|[1-9]?[0-9])/([89]|[12][0-9]|30)$" $cidr) -}}
{{- fail (printf "multiNode.vipCIDR must be an IPv4 CIDR with prefix /8 to /30 (got %q)" $cidr) -}}
{{- end -}}
{{- $cidr -}}
{{- end -}}

{{- define "gke-hibernaut.multiNodeConntrackPrimer" -}}
{{- $mode := "auto" -}}
{{- if and .Values.multiNode .Values.multiNode.conntrackPrimer (ne (trim (toString .Values.multiNode.conntrackPrimer)) "") -}}
{{- $mode = lower (trim (toString .Values.multiNode.conntrackPrimer)) -}}
{{- end -}}
{{- if not (has $mode (list "auto" "off")) -}}
{{- fail (printf "multiNode.conntrackPrimer must be auto or off (got %q)" $mode) -}}
{{- end -}}
{{- $mode -}}
{{- end -}}

{{- define "gke-hibernaut.multiNodeRestoreMSSFix" -}}
{{- $mode := "criu" -}}
{{- if and .Values.multiNode .Values.multiNode.restoreMssFix (ne (trim (toString .Values.multiNode.restoreMssFix)) "") -}}
{{- $mode = lower (trim (toString .Values.multiNode.restoreMssFix)) -}}
{{- end -}}
{{- if not (has $mode (list "criu" "route" "both")) -}}
{{- fail (printf "multiNode.restoreMssFix must be criu, route, or both (got %q)" $mode) -}}
{{- end -}}
{{- $mode -}}
{{- end -}}

{{- define "gke-hibernaut.multiNodeRestoreBarrierTimeout" -}}
{{- $val := "15m" -}}
{{- if and .Values.multiNode (kindIs "map" .Values.multiNode) (hasKey .Values.multiNode "restoreBarrierTimeout") (not (kindIs "invalid" .Values.multiNode.restoreBarrierTimeout)) (ne (trim (toString .Values.multiNode.restoreBarrierTimeout)) "") -}}
{{- $val = trim (toString .Values.multiNode.restoreBarrierTimeout) -}}
{{- end -}}
{{- if not (regexMatch "^([0-9]+(h|m|s))+$" $val) -}}
{{- fail (printf "multiNode.restoreBarrierTimeout must be a Go duration using h/m/s units (got %q)" $val) -}}
{{- end -}}
{{- $sec := int64 (include "gke-hibernaut.multiNodeDurationSeconds" $val) -}}
{{- if or (lt $sec 10) (gt $sec 7200) -}}
{{- fail (printf "multiNode.restoreBarrierTimeout must be between 10s and 2h (got %q)" $val) -}}
{{- end -}}
{{- $val -}}
{{- end -}}

{{- define "gke-hibernaut.multiNodeDurationSeconds" -}}
{{- $input := . -}}
{{- $total := int64 0 -}}
{{- range $tok := regexFindAll "[0-9]+[hms]" $input -1 -}}
{{- $raw := "" -}}
{{- $mult := int64 1 -}}
{{- if hasSuffix "h" $tok -}}
{{- $raw = trimSuffix "h" $tok -}}
{{- $mult = int64 3600 -}}
{{- else if hasSuffix "m" $tok -}}
{{- $raw = trimSuffix "m" $tok -}}
{{- $mult = int64 60 -}}
{{- else -}}
{{- $raw = trimSuffix "s" $tok -}}
{{- end -}}
{{- $digits := regexReplaceAll "^0+" $raw "" -}}
{{- if eq $digits "" -}}
{{- $digits = "0" -}}
{{- end -}}
{{- if gt (len $digits) 9 -}}
{{- fail (printf "multiNode duration %q overflows supported range" $input) -}}
{{- end -}}
{{- $total = add $total (mul (int64 $digits) $mult) -}}
{{- if gt $total 1000000000000 -}}
{{- fail (printf "multiNode duration %q overflows supported range" $input) -}}
{{- end -}}
{{- end -}}
{{- printf "%d" $total -}}
{{- end -}}

{{- define "gke-hibernaut.multiNodeHoldPolicy" -}}
{{- $hp := dict -}}
{{- if and .Values.multiNode (kindIs "map" .Values.multiNode) (hasKey .Values.multiNode "holdPolicy") -}}
{{- $rawHP := index .Values.multiNode "holdPolicy" -}}
{{- if kindIs "map" $rawHP -}}
{{- $hp = $rawHP -}}
{{- end -}}
{{- end -}}
{{- $defaults := dict
  "spotGPU" (dict "mode" "auto" "bindTimeout" "480s" "holdTimeout" "900s" "maxHoldNodes" (int64 8))
  "nonSpotGPU" (dict "mode" "auto" "bindTimeout" "480s" "holdTimeout" "900s" "maxHoldNodes" (int64 8))
  "spotCPU" (dict "mode" "auto" "bindTimeout" "180s" "holdTimeout" "300s" "maxHoldNodes" (int64 16))
  "nonSpotCPU" (dict "mode" "auto" "bindTimeout" "180s" "holdTimeout" "300s" "maxHoldNodes" (int64 16))
-}}
{{- $out := dict -}}
{{- range $clsName := list "spotGPU" "nonSpotGPU" "spotCPU" "nonSpotCPU" -}}
{{- $def := index $defaults $clsName -}}
{{- $mode := index $def "mode" -}}
{{- $bind := index $def "bindTimeout" -}}
{{- $hold := index $def "holdTimeout" -}}
{{- $maxNodes := index $def "maxHoldNodes" -}}
{{- $bindExplicit := false -}}
{{- if and (hasKey $hp $clsName) (kindIs "map" (index $hp $clsName)) -}}
{{- $cfg := index $hp $clsName -}}
{{- if and (hasKey $cfg "mode") (not (kindIs "invalid" (index $cfg "mode"))) (ne (trim (toString (index $cfg "mode"))) "") -}}
{{- $mode = lower (trim (toString (index $cfg "mode"))) -}}
{{- if not (has $mode (list "auto" "survivor-hold" "full-gang")) -}}
{{- fail (printf "multiNode.holdPolicy.%s.mode must be auto, survivor-hold, or full-gang (got %q)" $clsName $mode) -}}
{{- end -}}
{{- end -}}
{{- if and (hasKey $cfg "holdTimeout") (not (kindIs "invalid" (index $cfg "holdTimeout"))) (ne (trim (toString (index $cfg "holdTimeout"))) "") -}}
{{- $hold = trim (toString (index $cfg "holdTimeout")) -}}
{{- if not (regexMatch "^([0-9]+(h|m|s))+$" $hold) -}}
{{- fail (printf "multiNode.holdPolicy.%s.holdTimeout must be a Go duration using h/m/s units (got %q)" $clsName $hold) -}}
{{- end -}}
{{- end -}}
{{- if and (hasKey $cfg "bindTimeout") (not (kindIs "invalid" (index $cfg "bindTimeout"))) (ne (trim (toString (index $cfg "bindTimeout"))) "") -}}
{{- $bind = trim (toString (index $cfg "bindTimeout")) -}}
{{- if not (regexMatch "^([0-9]+(h|m|s))+$" $bind) -}}
{{- fail (printf "multiNode.holdPolicy.%s.bindTimeout must be a Go duration using h/m/s units (got %q)" $clsName $bind) -}}
{{- end -}}
{{- $bindExplicit = true -}}
{{- end -}}
{{- if and (hasKey $cfg "maxHoldNodes") (not (kindIs "invalid" (index $cfg "maxHoldNodes"))) -}}
{{- $maxNodes = int64 (index $cfg "maxHoldNodes") -}}
{{- if or (lt $maxNodes 0) (gt $maxNodes 254) -}}
{{- fail (printf "multiNode.holdPolicy.%s.maxHoldNodes must be between 0 and 254 (got %d)" $clsName $maxNodes) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- $holdSec := int64 (include "gke-hibernaut.multiNodeDurationSeconds" $hold) -}}
{{- $bindSec := int64 (include "gke-hibernaut.multiNodeDurationSeconds" $bind) -}}
{{- if or (lt $holdSec 10) (gt $holdSec 1800) -}}
{{- fail (printf "multiNode.holdPolicy.%s.holdTimeout must be between 10s and 30m (got %q)" $clsName $hold) -}}
{{- end -}}
{{- if or (lt $bindSec 10) (gt $bindSec 1800) -}}
{{- fail (printf "multiNode.holdPolicy.%s.bindTimeout must be between 10s and 30m (got %q)" $clsName $bind) -}}
{{- end -}}
{{- if gt $bindSec $holdSec -}}
{{- if $bindExplicit -}}
{{- fail (printf "multiNode.holdPolicy.%s.bindTimeout (%s) must not exceed holdTimeout (%s)" $clsName $bind $hold) -}}
{{- end -}}
{{- $bind = $hold -}}
{{- end -}}
{{- $_ := set $out $clsName (dict "mode" $mode "bindTimeout" $bind "holdTimeout" $hold "maxHoldNodes" $maxNodes) -}}
{{- end -}}
{{- $budget := float64 0 -}}
{{- if and (hasKey $hp "idleBudgetGPUHours") (not (kindIs "invalid" (index $hp "idleBudgetGPUHours"))) (ne (trim (toString (index $hp "idleBudgetGPUHours"))) "") -}}
{{- $rawBudget := index $hp "idleBudgetGPUHours" -}}
{{- if kindIs "string" $rawBudget -}}
{{- $sBudget := trim $rawBudget -}}
{{- if not (regexMatch "^[0-9]+(\\.[0-9]+)?$" $sBudget) -}}
{{- fail (printf "multiNode.holdPolicy.idleBudgetGPUHours must be a non-negative number (got %q)" $sBudget) -}}
{{- end -}}
{{- $budget = float64 $sBudget -}}
{{- else -}}
{{- $budget = float64 $rawBudget -}}
{{- end -}}
{{- if lt $budget 0.0 -}}
{{- fail (printf "multiNode.holdPolicy.idleBudgetGPUHours must be non-negative (got %v)" $budget) -}}
{{- end -}}
{{- end -}}
{{- $_ := set $out "idleBudgetGPUHours" $budget -}}
{{- $out | toJson -}}
{{- end -}}
