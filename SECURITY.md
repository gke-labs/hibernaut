# Security Policy

This is not an officially supported Google product.

<a id="3-security-vulnerability-vs-bug-reporting"></a>
<a id="security-vulnerabilities-only-httpsgcovulnz"></a>

## Report a vulnerability

To report a suspected **security vulnerability** in Hibernaut, submit your report exclusively through **<https://g.co/vulnz>**.

- Reports submitted to `https://g.co/vulnz` are triaged by the Google Security Team in accordance with Google's Open Source Software Vulnerability Reward Program (<https://bughunters.google.com/open-source-security>; see program rules at <https://bughunters.google.com/about/rules/open-source/google-open-source-software-vulnerability-reward-program-rules>).
- Please do **not** report security vulnerabilities via email, issues, or pull requests, and **never attach raw GCS checkpoint chunks, process/GPU memory dumps, or credentials**.

<a id="non-security-bug-reports--evaluation-questions"></a>

## Report a bug or ask a question

For bugs and questions that are not security vulnerabilities, open an issue on [GitHub](https://github.com/gke-labs/hibernaut/issues). Do not use `https://g.co/vulnz` for these reports.

To help diagnose the problem, attach a bundle from [`hack/collect-debug.sh`](./hack/collect-debug.sh). The script writes owner-only files (`umask 077`) and redacts credentials, tokens, signed URLs, HMAC keys, Kubernetes Secret payloads, and environment values outside a diagnostic allowlist. [Troubleshooting Section 1](./docs/troubleshooting-and-uninstall.md#1-collect-diagnostics-first-hackcollect-debugsh) lists every redaction.

> [!WARNING]
> `hack/collect-debug.sh` does not redact container `command` and `args` arrays, Pod or `Hibernaut` annotations (other than `kubectl.kubernetes.io/last-applied-configuration`), or workload process command lines in `hibernaut-agent` logs. Never pass secrets through command-line flags or annotations, and review the extracted bundle before you share it. Never attach raw checkpoint chunks, process or GPU memory dumps, or credentials.

<a id="1-executive-summary-for-security--platform-reviewers"></a>

## Security summary for platform reviewers

- **Privilege split:** `hibernaut-controller` (2 replicas in `hibernaut-system`) runs unprivileged as non-root (`65532:65532`) with a read-only root filesystem, no privilege escalation, all capabilities dropped, and the `RuntimeDefault` seccomp profile. `hibernaut-agent` runs privileged on GPU nodes only, with `hostPID`, `hostNetwork` (loopback ports `127.0.0.1:18443` and `127.0.0.1:2113`), and 10 `hostPath` volumes (6 read-only), and it has no Kubernetes RBAC write access to Pods, Nodes, Jobs, or Secrets. The Experimental `hibernaut-agent-cpu` DaemonSet runs the same image with the same service account and privileges only on `amd64` non-GPU, non-TPU nodes labeled `hibernaut-enabled=true`, with 9 `hostPath` volumes and no NVIDIA driver mount. The `ValidatingAdmissionPolicy` objects `hibernaut-agent-node-scope-status`, `hibernaut-pod-annotation-guard`, and `hibernaut-spec-guard` limit each agent to status updates for its own node, block user-set internal Pod annotations, and protect `Hibernaut.spec`.
- **One trust domain per cluster:** The agent holds bucket-wide object storage permissions (`roles/storage.objectUser` and `roles/storage.bucketViewer` on Cloud Storage) and the cluster's `manifest-hmac-key`, so **compromising one GPU node compromises every snapshot in that cluster's bucket**. With `storage.provider: "s3"`, the same applies to the static key in the Secret named by `storage.s3.credentialsSecretRef`. Only the controller and the agent read that Secret, never workload Pods; scope the key to the snapshot bucket and rotate it like any long-lived credential. Separate trust domains **must** use separate clusters, buckets, and HMAC Secrets. Node pools and `agent.nodeSelector` separate cooperative teams, not mutually untrusted tenants.
- **Minimal node identity:** On GKE, all GPU node pools and node auto-provisioning defaults must use a dedicated minimal IAM service account with `--workload-metadata=GKE_METADATA`, never the Compute Engine default service account. On other Kubernetes clusters using `storage.provider: "s3"`, scope the static credentials Secret strictly to the snapshot bucket.
- **Host changes:** The agent writes 4 seccomp profiles under `/var/lib/kubelet/seccomp/profiles/`, a `nosuid,nodev` binary mount at `/var/lib/hibernaut/bin`, and a `systemd-logind` drop-in (`InhibitDelayMaxSec=150s`). During capture and restore, it freezes Pod cgroups, reclaims page cache, and temporarily raises Pod memory limits, tracked by crash-safe markers and reverted afterward.
- **Confined capture and restore:** `criu restore` runs from the agent's read-only root filesystem and enters the container's staging mount namespace only after its plugins load. Capture holds the Pod's cgroups frozen while it archives writable files. Restore pins each verified `emptyDir` mount by device and inode, refuses CSI volumes, `hostPath` mounts, and symlink escapes, and strips `setuid`, `setgid`, and file capability attributes from files created at runtime.
- **Checkpoint data sensitivity:** Checkpoints contain all container process RAM and GPU memory, including training data, model weights, environment variables, in-memory secrets, and projected ServiceAccount tokens. Large captures can spill to node ephemeral disk (`/ephemeral-staging`). For proprietary models or sensitive data, use customer-managed encryption keys (CMEK) on the bucket (`defaultKmsKeyName`) and on node boot disks (`bootDiskKmsKey`).
- **Pod Security residual (KEP-4940):** On Kubernetes 1.34 and later, workload namespaces that enforce `baseline` pin `pod-security.kubernetes.io/enforce-version: v1.33` so that kubelet accepts Hibernaut's loopback `preStop` hook (`127.0.0.1:18443/prestop`). Kubelet sends probe and hook requests from the node's network namespace, so that pin lets a Pod in the namespace use probe or hook `host` fields to send blind SSRF requests to node-local or link-local endpoints and bypass NetworkPolicy egress rules. Restrict those fields with a `ValidatingAdmissionPolicy`; all other `baseline` controls stay in force.
- **Supply chain:** You build the image from source in your own environment using `make docker-build` (any OCI registry) or, on Google Cloud, [`cloudbuild.yaml`](./cloudbuild.yaml), which records verified SLSA provenance (`options.requestedVerifyOption: VERIFIED`) and generates SPDX and CycloneDX SBOMs with `syft`. The SBOMs cover the runtime image's Ubuntu packages and Go modules. Components compiled in builder stages, namely the upstream CRIU development snapshot `f3c21d7092fc81a4a4b7751f6bb6d190e2c7b03b`, the `CuInterpose` Rust crates, and static C helpers, are listed in [`THIRD_PARTY_NOTICES.md`](./THIRD_PARTY_NOTICES.md) and in `/legal/CRIU/` inside the image.

<a id="2-complete-architecture--data-handling-guide"></a>

## Further reading

[`docs/security-model.md`](./docs/security-model.md) is the complete security and data-handling guide. It covers:

- The agent's capabilities, all 10 `hostPath` mounts, its host filesystem changes, and its cgroup operations.
- Blast radius, trust-domain isolation across clusters, MultiKueue `LocalQueue` RBAC scoping, and node identity configuration.
- Capture and restore confinement, and what the Docker build checks verify compared with live GKE verification.
- Data at rest and in transit, CMEK setup, retention windows, and cost drivers.
- Admission and runtime refusal rules, Pod spec anti-hijack checks, HMAC Secret rotation without restarts, and emergency break-glass steps.
