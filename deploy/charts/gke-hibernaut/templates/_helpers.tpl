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

{{- define "gke-hibernaut.validateStockoutHoldDuration" -}}
{{- $raw := trim (toString (. | default "45s")) -}}
{{- if not (regexMatch "^([0-9]+(ms|s|m|h))+$" $raw) -}}
{{- fail (printf "controller.multiKueueStockoutHold.holdDuration %q must be a positive Go duration between 5s and 5m (for example \"45s\" or \"2m\")" $raw) -}}
{{- end -}}
{{- $totalMs := 0 -}}
{{- range $part := (regexFindAll "[0-9]+(ms|s|m|h)" $raw -1) -}}
{{- if hasSuffix "ms" $part -}}
{{- $totalMs = add $totalMs (int (trimSuffix "ms" $part)) -}}
{{- else if hasSuffix "h" $part -}}
{{- $totalMs = add $totalMs (mul (int (trimSuffix "h" $part)) 3600000) -}}
{{- else if hasSuffix "m" $part -}}
{{- $totalMs = add $totalMs (mul (int (trimSuffix "m" $part)) 60000) -}}
{{- else if hasSuffix "s" $part -}}
{{- $totalMs = add $totalMs (mul (int (trimSuffix "s" $part)) 1000) -}}
{{- end -}}
{{- end -}}
{{- if or (lt $totalMs 5000) (gt $totalMs 300000) -}}
{{- fail (printf "controller.multiKueueStockoutHold.holdDuration %q must be between 5s and 5m (5000ms..300000ms)" $raw) -}}
{{- end -}}
{{- end -}}

{{- define "gke-hibernaut.image" -}}
{{- $repo := required "image.repository is required (for example: --set image.repository=us-central1-docker.pkg.dev/my-project/gke-hibernaut/gke-hibernaut)" (.Values.image.repository | default "" | trim) -}}
{{- $tag := .Values.image.tag | default .Chart.AppVersion -}}
{{- $digest := trim (.Values.image.digest | default "") -}}
{{- $allowTagOnly := include "gke-hibernaut.bool" (.Values.image.allowTagOnly | default false) -}}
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
  priorityDefaults:
    nodeSystemConfig:
      kubeletConfig:
        shutdownGracePeriodSeconds: {{ .graceTotal }}
        shutdownGracePeriodCriticalPodsSeconds: {{ .graceCrit }}
    {{- if .zones }}
    location:
      zones:
        {{- toYaml .zones | nindent 8 }}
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
    {{- else }}
    spot: false
    flexStart:
      enabled: true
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
  "HIBERNAUT_ORPHAN_SWEEP_GRACE"
  "HIBERNAUT_FAILED_SNAPSHOT_TTL_HOURS"
  "HIBERNAUT_REGIONAL_EGRESS_BUDGET_GBPS"
  "HIBERNAUT_ESTIMATED_NODE_RESTORE_GBPS"
  "HIBERNAUT_DEFAULT_CROSS_CLUSTER_STOCKOUT_EVICT_AFTER"
  "HIBERNAUT_MULTIKUEUE_STOCKOUT_HOLD_ENABLED"
  "HIBERNAUT_MULTIKUEUE_STOCKOUT_HOLD_DURATION"
  "HIBERNAUT_CUINTERPOSE_CARRIERS_FOR_ALL"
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
