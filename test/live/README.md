# Live Cluster Smoke Tests (`test/live/`, `v0.3.0`)

This directory provides parameterized Python smoke-test drivers ([`single_digest_gates.py`](./single_digest_gates.py) and [`drivers/`](./drivers), unit-tested by [`single_digest_gates_test.py`](./single_digest_gates_test.py)) that automate representative end-to-end Hibernaut verification legs against a user-supplied GKE Standard evaluation cluster and Artifact Registry repository.

> [!IMPORTANT]
> **Smoke-Driver Execution Contract (`--dry-run` vs `--run`):**
> - **Reference Smoke Scope:** [`drivers/*.py`](./drivers) implement representative end-to-end smoke legs (`1A`, `1D`, `2E`, `3A`, `4D`, `5A`, `5B`, `T1`, and `B1..B9`). Each gate definition in [`single_digest_gates.py`](./single_digest_gates.py) lists both the full gate specification and `implemented_smoke_legs`.
> - **`--dry-run` Never Claims Pass:** Both `single_digest_gates.py --dry-run` and `single_digest_gates.py --run --dry-run` emit `"status": "NOT_RUN"`, `"passed": null`, and `"all_passed": null` on the plan and on every leg.
> - **Fail-Closed Live `--run`:** Live `--run` exits non-zero (`1`) with `"passed": false` whenever any requested leg fails, is skipped (for example due to Spot stockout), or is not implemented in the reference smoke driver. Pass `--legs <codes>` (for example `--gate gate1 --legs 1A,1D`) when running only the implemented smoke subset of a multi-leg gate.
> - **Explicit Image Repository & Digest Requirement:** `ClusterClient.helm_upgrade_install` applies `deploy/charts/gke-hibernaut/crds/hibernauts.yaml` first and passes explicit `--set image.repository=...`, `--set image.tag=...`, and `--set image.digest=...` flags derived from `--image` / `HIBERNAUT_IMAGE`.

---

## 1. Directory Layout (`test/live/`)

| Path | Scope | Key Contents |
| :--- | :--- | :--- |
| [`single_digest_gates.py`](./single_digest_gates.py) & [`single_digest_gates_test.py`](./single_digest_gates_test.py) | **Smoke Dispatcher, Sanitizer & Result Verifier** | CLI entry point for `--dry-run`, `--run`, `--legs`, `--sanitize`, `--verify-results`, and `--audit-zero-leaks`, re-exporting `EXPECTED_RUNTIME_DIGEST` and probe manifest builders from `drivers.common`. |
| [`sdk_compat_gate.py`](./sdk_compat_gate.py) & [`sdk_compat_gate_test.py`](./sdk_compat_gate_test.py) | **10-Case Real-SDK Cross-Node Gate** | Lean live gate testing deterministic pre-restore -> cross-node restore -> post-restore behavior for `gcs`, `hf_streaming`, `grpc`, `otel`, `wandb`, `token_refresh`, `bigquery`, `postgres`, `sqlite`, and `ipython_kernel`, reusing the sanitizer helpers above. |
| [`drivers/`](./drivers) | **Parameterized Smoke Test Drivers** | `common.py` (`EXPECTED_RUNTIME_DIGEST`, `ClusterClient.wait_for_pod_running`, `execute_smoke_gate`), `gate1_confinement_upgrades.py` (`1A`, `1D`), `gate2_workloads_kueue_ab.py` (`2E`), `gate3_ha_8gpu_multikueue.py` (`3A`), `gate4_csi_gcsfuse_statefulset.py` (`4D`), `gate5_datacenter_skus.py` (`5A`, `5B`), `tier_a_regressions.py` (`T1`), and `tier_b_8gpu_matrix.py` (`B1..B9`). |

---

## 2. Running Smoke Tests & Sanitizing Output JSONs

```bash
# 1. Inspect the NOT_RUN smoke plan without contacting GCP or GKE:
python3 test/live/single_digest_gates.py --dry-run --gate all
python3 test/live/single_digest_gates.py --run --dry-run --gate gate1 --legs 1A,1D

# 2. Execute implemented smoke legs against an evaluation cluster:
python3 test/live/single_digest_gates.py --run --gate gate1 --legs 1A,1D \
  --project "${GCP_PROJECT}" \
  --cluster-prefix "${HIBERNAUT_CLUSTER_PREFIX}" \
  --bucket-prefix "${HIBERNAUT_BUCKET_PREFIX}" \
  --image "us-central1-docker.pkg.dev/${GCP_PROJECT}/gke-hibernaut/gke-hibernaut:v0.3.0@sha256:<DIGEST>" \
  --results-dir /tmp/hibernaut-smoke-results/v0.3.0

# 3. Run offline unit tests for the smoke dispatcher, drivers, and sanitizer:
python3 -B test/live/single_digest_gates_test.py

# 4. Sanitize and verify exported JSON smoke results before sharing:
python3 test/live/single_digest_gates.py --sanitize /tmp/hibernaut-smoke-results/v0.3.0
python3 test/live/single_digest_gates.py --verify-results /tmp/hibernaut-smoke-results/v0.3.0 \
  --expected-digest sha256:<EXPECTED_DIGEST>
```

## 3. Automated Result Sanitization Rules

`single_digest_gates.py --sanitize` redacts environment-specific identifiers across JSON smoke reports:

- GCP project IDs and project numbers -> `<REDACTED_GCP_PROJECT>` / `<REDACTED_PROJECT_NUMBER>`
- Snapshot bucket names -> `<REDACTED_SNAPSHOT_BUCKET>`
- Evaluation cluster and node prefixes -> `hibernaut-eval-*`
- Usernames and email addresses -> `<REDACTED_OWNER>` / `<REDACTED_EMAIL>`
- RFC1918 private IPv4 literals (excluding `127.0.0.1` and `169.254.169.254`) -> `<REDACTED_INTERNAL_IP>`
- 13-digit NVIDIA GPU hardware serial numbers -> `<REDACTED_GPU_SERIAL>`
- Local workstation and `/tmp` scratch paths -> `<REDACTED_WORKSTATION_PATH>` / `<REDACTED_SCRATCH_DIR>`
