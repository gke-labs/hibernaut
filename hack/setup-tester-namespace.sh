#!/usr/bin/env bash
# Copyright 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

set -euo pipefail

usage() {
  cat <<'EOF'
Usage:
  hack/setup-tester-namespace.sh --principal <id> --iam-member <user@domain> [options]

Provisions an isolated Kubernetes namespace (tester-<id>) for team or evaluation
testing on a shared Kubernetes cluster, with namespace-scoped RBAC (zero
cluster-admin or cross-namespace access) and a hard GPU/Pod ResourceQuota.

Options:
      --principal <id>          Short lowercase namespace/team ID (or pass as first positional arg)
      --iam-member <email>      Required IAM user principal email for Kubernetes RoleBinding
                                (for example: --iam-member alice@example.com; aliases: --email, --user-principal)
      --email <email>           Alias for --iam-member <email>
      --user-principal <email>  Alias for --iam-member <email>
      --budget-owner <owner>    Spot GPU budget owner label (default: <id>)
      --max-gpus <N>            Hard nvidia.com/gpu request & limit quota in namespace
                                (default: 16, sized so an 8-GPU job can pre-stage its overlapping replacement Pod in parallel)
      --max-pods <M>            Hard Pod count quota in namespace (default: 16)
      --with-kueue              Grant Kueue workload delete/list/watch RBAC, localqueue read RBAC,
                                and create a namespace LocalQueue (lq-hibernaut -> <cluster-queue>)
      --cluster-queue <name>    Target Kueue ClusterQueue for --with-kueue (default: cq-hibernaut; pass "" to skip LocalQueue)
      --local-queue <name>      Namespace LocalQueue name created by --with-kueue (default: lq-hibernaut)
      --dry-run                 Render the exact Kubernetes YAML to stdout without calling kubectl
  -h, --help                    Show this help message and exit

Examples:
  hack/setup-tester-namespace.sh --principal alice --iam-member alice@example.com --max-gpus 16
  hack/setup-tester-namespace.sh --principal alice --iam-member alice@example.com --with-kueue --cluster-queue cq-hibernaut
  hack/setup-tester-namespace.sh --principal alice --iam-member alice@example.com --max-gpus 16 --dry-run
EOF
}

PRINCIPAL_ID=""
EMAIL=""
BUDGET_OWNER=""
MAX_GPUS="16"
MAX_PODS="16"
WITH_KUEUE="false"
CLUSTER_QUEUE="cq-hibernaut"
CLUSTER_QUEUE_SET="false"
LOCAL_QUEUE="lq-hibernaut"
DRY_RUN="false"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --principal|--ldap)
      [[ $# -ge 2 ]] || { echo "Error: $1 requires an argument" >&2; exit 1; }
      PRINCIPAL_ID="$2"
      shift 2
      ;;
    --iam-member|--email|--user-principal)
      [[ $# -ge 2 ]] || { echo "Error: $1 requires an argument" >&2; exit 1; }
      EMAIL="$2"
      shift 2
      ;;
    --budget-owner)
      [[ $# -ge 2 ]] || { echo "Error: --budget-owner requires an argument" >&2; exit 1; }
      BUDGET_OWNER="$2"
      shift 2
      ;;
    --max-gpus)
      [[ $# -ge 2 ]] || { echo "Error: --max-gpus requires an argument" >&2; exit 1; }
      MAX_GPUS="$2"
      shift 2
      ;;
    --max-pods)
      [[ $# -ge 2 ]] || { echo "Error: --max-pods requires an argument" >&2; exit 1; }
      MAX_PODS="$2"
      shift 2
      ;;
    --with-kueue)
      WITH_KUEUE="true"
      shift
      ;;
    --cluster-queue)
      [[ $# -ge 2 ]] || { echo "Error: --cluster-queue requires an argument" >&2; exit 1; }
      CLUSTER_QUEUE="$2"
      CLUSTER_QUEUE_SET="true"
      shift 2
      ;;
    --local-queue)
      [[ $# -ge 2 ]] || { echo "Error: --local-queue requires an argument" >&2; exit 1; }
      LOCAL_QUEUE="$2"
      shift 2
      ;;
    --dry-run)
      DRY_RUN="true"
      shift
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    -*)
      echo "Error: unknown flag: $1" >&2
      usage >&2
      exit 1
      ;;
    *)
      if [[ -z "${PRINCIPAL_ID}" ]]; then
        PRINCIPAL_ID="$1"
        shift
      else
        echo "Error: unexpected positional argument: $1" >&2
        usage >&2
        exit 1
      fi
      ;;
  esac
done

if [[ -z "${PRINCIPAL_ID}" ]]; then
  echo "Error: <id> is required (pass --principal <id> or positional <id>)" >&2
  usage >&2
  exit 1
fi

if [[ ! "${PRINCIPAL_ID}" =~ ^[a-z0-9]([a-z0-9-]{0,48}[a-z0-9])?$ ]]; then
  echo "Error: invalid --principal '${PRINCIPAL_ID}' (must be lowercase alphanumeric / hyphens, <= 50 chars)" >&2
  exit 1
fi

if [[ -z "${BUDGET_OWNER}" ]]; then
  BUDGET_OWNER="${PRINCIPAL_ID}"
fi

if [[ ! "${BUDGET_OWNER}" =~ ^[a-z0-9]([a-z0-9-]{0,48}[a-z0-9])?$ ]]; then
  echo "Error: invalid --budget-owner '${BUDGET_OWNER}'" >&2
  exit 1
fi

if [[ ! "${MAX_GPUS}" =~ ^[0-9]+$ ]]; then
  echo "Error: --max-gpus must be a non-negative integer (got '${MAX_GPUS}')" >&2
  exit 1
fi

if [[ ! "${MAX_PODS}" =~ ^[1-9][0-9]*$ ]]; then
  echo "Error: --max-pods must be a positive integer (got '${MAX_PODS}')" >&2
  exit 1
fi

if [[ -z "${EMAIL}" ]]; then
  echo "Error: --iam-member <user@domain> is required for RoleBinding subject" >&2
  usage >&2
  exit 1
fi

if [[ ! "${EMAIL}" =~ ^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}$ ]]; then
  echo "Error: invalid --iam-member '${EMAIL}' (must be a valid email address)" >&2
  exit 1
fi

if [[ "${CLUSTER_QUEUE_SET}" == "true" && "${WITH_KUEUE}" != "true" ]]; then
  WITH_KUEUE="true"
fi

if [[ "${WITH_KUEUE}" == "true" ]]; then
  if [[ -n "${CLUSTER_QUEUE}" ]]; then
    if [[ ! "${CLUSTER_QUEUE}" =~ ^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$ ]]; then
      echo "Error: invalid --cluster-queue '${CLUSTER_QUEUE}' (must be DNS-1123 label)" >&2
      exit 1
    fi
    if [[ ! "${LOCAL_QUEUE}" =~ ^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$ ]]; then
      echo "Error: invalid --local-queue '${LOCAL_QUEUE}' (must be DNS-1123 label)" >&2
      exit 1
    fi
  fi
fi

TESTER_NS="tester-${PRINCIPAL_ID}"
KUEUE_API_VERSION="kueue.x-k8s.io/v1beta2"
if [[ "${DRY_RUN}" != "true" && "${WITH_KUEUE}" == "true" && -n "${CLUSTER_QUEUE}" ]] && command -v kubectl >/dev/null 2>&1; then
  if ! kubectl get --raw /apis/kueue.x-k8s.io/v1beta2 >/dev/null 2>&1 && kubectl get --raw /apis/kueue.x-k8s.io/v1beta1 >/dev/null 2>&1; then
    KUEUE_API_VERSION="kueue.x-k8s.io/v1beta1"
  fi
fi

render_manifest() {
  cat <<EOF
# Copyright 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
apiVersion: v1
kind: Namespace
metadata:
  name: ${TESTER_NS}
  labels:
    app.kubernetes.io/part-of: gke-hibernaut
    app.kubernetes.io/managed-by: setup-tester-namespace
    hibernaut.gke.io/tester: "${PRINCIPAL_ID}"
    # Pin PSA baseline to v1.33: Kubernetes v1.34+ (KEP-4940) forbids probe/lifecycle
    # httpGet.host and tcpSocket.host in baseline:latest because kubelet originates
    # httpGet and tcpSocket probes from the node host network namespace (meaning an
    # unrestricted probe host field can cause node-originated blind SSRF or bypass
    # Pod NetworkPolicy egress rules). Hibernaut's mutating webhook injects
    # lifecycle.preStop.httpGet.host="127.0.0.1" (port 18443) so kubelet reaches the
    # node-local hibernaut-agent loopback listener. Pinning enforce-version to v1.33
    # relaxes Kubernetes v1.34+'s prohibition on httpGet.host / tcpSocket.host for
    # Pods in this namespace (creating a node-originated blind SSRF / NetworkPolicy
    # egress bypass surface unless restricted by an admission policy), while preserving
    # all other baseline checks (privileged, hostNamespaces, hostPath, hostPorts,
    # capabilities, procMount, seccomp, sysctls).
    pod-security.kubernetes.io/enforce: "baseline"
    pod-security.kubernetes.io/enforce-version: "v1.33"
    pod-security.kubernetes.io/warn: "restricted"
    pod-security.kubernetes.io/audit: "restricted"
    hibernaut.gke.io/budget-owner: "${BUDGET_OWNER}"
---
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: hibernaut-tester-edit
  namespace: ${TESTER_NS}
  labels:
    app.kubernetes.io/part-of: gke-hibernaut
    hibernaut.gke.io/tester: "${PRINCIPAL_ID}"
rules:
- apiGroups: [""]
  resources:
  - pods
  - pods/exec
  - pods/portforward
  - configmaps
  - services
  - persistentvolumeclaims
  verbs: ["get", "list", "watch", "create", "update", "patch", "delete"]
- apiGroups: [""]
  resources:
  - pods/log
  - events
  - resourcequotas
  verbs: ["get", "list", "watch"]
- apiGroups: ["batch"]
  resources: ["jobs"]
  verbs: ["get", "list", "watch", "create", "update", "patch", "delete"]
- apiGroups: ["apps"]
  resources: ["statefulsets"]
  verbs: ["get", "list", "watch", "create", "update", "patch", "delete"]
- apiGroups: ["jobset.x-k8s.io"]
  resources: ["jobsets"]
  verbs: ["get", "list", "watch", "create", "update", "patch", "delete"]
- apiGroups: ["kubeflow.org"]
  resources: ["pytorchjobs"]
  verbs: ["get", "list", "watch", "create", "update", "patch", "delete"]
EOF
  if [[ "${WITH_KUEUE}" == "true" ]]; then
    cat <<'EOF'
- apiGroups: ["kueue.x-k8s.io"]
  resources: ["workloads"]
  verbs: ["get", "list", "watch", "delete"]
- apiGroups: ["kueue.x-k8s.io"]
  resources: ["localqueues"]
  verbs: ["get", "list", "watch"]
EOF
  else
    cat <<'EOF'
- apiGroups: ["kueue.x-k8s.io"]
  resources: ["workloads", "localqueues"]
  verbs: ["get", "list", "watch"]
EOF
  fi
  cat <<EOF
# Tester patch/update on hibernauts is preserved so simulated preemption
# (kubectl annotate hibernaut NAME hibernaut.gke.io/trigger-preemption=true)
# works while the chart-managed hibernaut-spec-guard ValidatingAdmissionPolicy
# blocks non-controller creation of Hibernaut CRs or mutation of Hibernaut.spec.
- apiGroups: ["hibernaut.gke.io"]
  resources: ["hibernauts"]
  verbs: ["get", "list", "watch", "delete", "patch", "update"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: hibernaut-tester-edit-binding
  namespace: ${TESTER_NS}
  labels:
    app.kubernetes.io/part-of: gke-hibernaut
    hibernaut.gke.io/tester: "${PRINCIPAL_ID}"
subjects:
- kind: User
  name: "${EMAIL}"
  apiGroup: rbac.authorization.k8s.io
roleRef:
  kind: Role
  name: hibernaut-tester-edit
  apiGroup: rbac.authorization.k8s.io
---
apiVersion: v1
kind: ResourceQuota
metadata:
  name: hibernaut-tester-gpu-quota
  namespace: ${TESTER_NS}
  labels:
    app.kubernetes.io/part-of: gke-hibernaut
    hibernaut.gke.io/tester: "${PRINCIPAL_ID}"
    hibernaut.gke.io/budget-owner: "${BUDGET_OWNER}"
spec:
  hard:
    requests.nvidia.com/gpu: "${MAX_GPUS}"
    limits.nvidia.com/gpu: "${MAX_GPUS}"
    pods: "${MAX_PODS}"
EOF
  if [[ "${WITH_KUEUE}" == "true" && -n "${CLUSTER_QUEUE}" ]]; then
    cat <<EOF
---
apiVersion: ${KUEUE_API_VERSION}
kind: LocalQueue
metadata:
  name: ${LOCAL_QUEUE}
  namespace: ${TESTER_NS}
  labels:
    app.kubernetes.io/part-of: gke-hibernaut
    hibernaut.gke.io/tester: "${PRINCIPAL_ID}"
spec:
  clusterQueue: ${CLUSTER_QUEUE}
EOF
  fi
}

if [[ "${DRY_RUN}" == "true" ]]; then
  render_manifest
  exit 0
fi

if ! command -v kubectl >/dev/null 2>&1; then
  echo "Error: kubectl is required in PATH (or pass --dry-run)" >&2
  exit 1
fi

render_manifest | kubectl apply -f -
echo "Provisioned isolated tester namespace '${TESTER_NS}' for ${EMAIL} (max GPUs: ${MAX_GPUS}, max Pods: ${MAX_PODS})."
