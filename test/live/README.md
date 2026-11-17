# GKE Hibernaut Live Gate Evidence & Reference Smoke Tests (`test/live/`, `v0.1.0`)

This directory contains two distinct layers for **GKE Hibernaut** live verification:

1. **Full Sanitized Release-Candidate Gate Records (`results/`, internal engineering checkouts only):** Archived JSON evidence from the comprehensive multi-cluster release-candidate verification suites (`v0.1.0-alpha.10` through `v0.1.0-rc.17`). Note that `test/live/results/` is retained in internal engineering repository checkouts for auditability and is omitted from external Customer PoC distributions (`gke-labs/hibernaut` and `dist/gke-hibernaut-v0.1.0-poc.tar.gz`).
2. **Parameterized Reference Smoke Tests ([`single_digest_gates.py`](./single_digest_gates.py) & [`drivers/`](./drivers)):** Portable, zero-internal-default Python smoke test drivers (unit-tested via [`single_digest_gates_test.py`](./single_digest_gates_test.py)) that automate representative live cluster smoke legs (`1A`+`1D`, `2E`, `3A`, `4D`, `5A`+`5B`, `T1`, and `B1..B9`) against any user-supplied GKE evaluation cluster and Artifact Registry repository.

> [!IMPORTANT]
> **Honest Smoke-Driver Contract (`--dry-run` vs `--run`):**
> - **Reference Smoke Scope:** [`drivers/*.py`](./drivers) implement representative end-to-end smoke legs rather than the full multi-cluster fault-injection orchestration archived under `results/` (in internal checkouts). Each gate definition in [`single_digest_gates.py`](./single_digest_gates.py) lists both the full gate specification and `implemented_smoke_legs`.
> - **`--dry-run` Never Claims Pass:** Both `single_digest_gates.py --dry-run` and `single_digest_gates.py --run --dry-run` emit `"status": "NOT_RUN"`, `"passed": null`, and `"all_passed": null` on the plan and on every leg.
> - **Fail-Closed Live `--run`:** Live `--run` exits non-zero (`1`) with `"passed": false` whenever any requested leg fails, is skipped (for example due to Spot stockout), or is not implemented in the reference smoke driver. Pass `--legs <codes>` (for example `--gate gate1 --legs 1A,1D`) when running only the implemented smoke subset of a multi-leg gate.
> - **Explicit Image Repository Requirement:** `ClusterClient.helm_upgrade_install` applies `deploy/charts/gke-hibernaut/crds/hibernauts.yaml` first and passes explicit `--set image.repository=...`, `--set image.tag=...`, and `--set image.digest=...` flags derived from `--image` / `HIBERNAUT_IMAGE`.

---

## 1. Directory Layout (`test/live/`)

| Path | Scope | Key Contents |
| :--- | :--- | :--- |
| [`single_digest_gates.py`](./single_digest_gates.py) & [`single_digest_gates_test.py`](./single_digest_gates_test.py) | **Reference Smoke Dispatcher, Sanitizer & Result Verifier** | CLI entry point for `--dry-run`, `--run`, `--legs`, `--sanitize`, `--verify-results`, and `--audit-zero-leaks`, re-exporting `EXPECTED_RUNTIME_DIGEST` and probe manifest builders from `drivers.common`. |
| [`drivers/`](./drivers) | **Parameterized Reference Smoke Test Drivers** | `common.py` (`EXPECTED_RUNTIME_DIGEST`, `ClusterClient.wait_for_pod_running`, `execute_smoke_gate`), `gate1_confinement_upgrades.py` (`1A`, `1D`), `gate2_workloads_kueue_ab.py` (`2E`), `gate3_ha_8gpu_multikueue.py` (`3A`), `gate4_csi_gcsfuse_statefulset.py` (`4D`), `gate5_datacenter_skus.py` (`5A`, `5B`), `rc15_tier_a_regressions.py` (`T1`), and `rc15_tier_b_8gpu_matrix.py` (`B1..B9`). |
| [`preshare_gates.py`](./preshare_gates.py) | **Historical Stage 2 Harness (`alpha.10` through `rc.9`)** | Retained for historical `v0.1.0-alpha.10` through `v0.1.0-rc.9` (`s1_*`, `s3_g1_*`, `s5_*`, `s8_*`) reference and dry-run checks; requires explicit `--project` / `GCP_PROJECT` on live runs. |
| `results/v0.1.0-rc.15/` .. `results/v0.1.0-rc.17/` *(internal checkouts only)* | **`v0.1.0-rc.15` - `v0.1.0-rc.17` Full Internal Gate Records** | `summary.json`, `gate1`..`gate5`, `rc15-tier-a-targeted-regressions.json`, and `rc15-tier-b-8gpu-datacenter-sweep.json` (with `passed: null` on unexecuted stockout/quota SKUs and explicit Tier B run provenance). |
| `results/v0.1.0-rc.12/` .. `results/v0.1.0-rc.14/` *(internal checkouts only)* | **`v0.1.0-rc.12` - `v0.1.0-rc.14` Confinement & CSI Gate Records** | `summary.json` and per-gate JSON reports across dual-kernel confinement, CSI pre-commit `syncfs`, and agent-rooted `criu restore`. |
| `results/v0.1.0-rc.8/` .. `results/v0.1.0-rc.11/` *(internal checkouts only)* | **Historical `rc.8` (`26.75 h` Organic Spot Soak) through `rc.11` Records** | `26.75 h` organic GCE Spot soak (`5/5` same-architecture warm restores, `0` corruptions), Node Auto-Provisioning `0 -> 1` scale-up, and dual-kernel IPC/security gates. |
| `results/v0.1.0-rc.1/` *(internal checkouts only)* | **Historical `v0.1.0-rc.1` Simulated-Eviction 9-SKU Baseline** | Pre-agent-rooted (`v0.1.0-rc.1`) simulated-eviction (`kubectl delete pod`) full-node multi-GPU campaign (`VRAM-Max` + `VRAM+RAM-Max`, `54/54` multi-hop cycles, `0` bit errors) across `g2-8g.json` .. `a4-8g.json`. |

---

## 2. Running Reference Smoke Tests & Sanitizing Gate Artifacts

```bash
# 1. Preview the NOT_RUN smoke plan without contacting GCP or GKE:
python3 test/live/single_digest_gates.py --dry-run --gate all
python3 test/live/single_digest_gates.py --run --dry-run --gate gate1 --legs 1A,1D

# 2. Execute implemented reference smoke legs against a parameterized evaluation cluster:
python3 test/live/single_digest_gates.py --run --gate gate1 --legs 1A,1D \
  --project "${GCP_PROJECT}" \
  --cluster-prefix "${HIBERNAUT_CLUSTER_PREFIX}" \
  --bucket-prefix "${HIBERNAUT_BUCKET_PREFIX}" \
  --image "us-central1-docker.pkg.dev/${GCP_PROJECT}/gke-hibernaut/gke-hibernaut:v0.1.0@sha256:<DIGEST>" \
  --results-dir /tmp/hibernaut-smoke-results/v0.1.0

# 3. Run unit tests for the smoke dispatcher, drivers, and sanitizer:
python3 -m unittest test/live/single_digest_gates_test.py

# 4. (Internal engineering checkouts with test/live/results/ present) Sanitize & verify result records:
# python3 test/live/single_digest_gates.py --sanitize test/live/results
# python3 test/live/single_digest_gates.py --verify-results test/live/results/v0.1.0-rc.17 \
#   --expected-digest sha256:<EXPECTED_DIGEST>
```

## 3. Automated Sanitization Rules

Both `single_digest_gates.py --sanitize` and [`hack/verify-compliance.sh`](../../hack/verify-compliance.sh) enforce zero sensitive or internal tokens across `test/live/results/**/*.json` (including underscore-delimited kubeconfig context strings):

- Internal GCP project IDs -> `<REDACTED_GCP_PROJECT>`
- GCP project numbers and GKE/Compute service account prefixes -> `<REDACTED_PROJECT_NUMBER>`
- Snapshot bucket names -> `<REDACTED_SNAPSHOT_BUCKET>`
- Evaluation cluster and node prefixes -> `hibernaut-eval-*`
- Internal owner usernames and corporate email addresses -> `<REDACTED_OWNER>` / `<REDACTED_EMAIL>`
- RFC1918 private IPv4 literals (excluding `127.0.0.1` and `169.254.169.254`) -> `<REDACTED_INTERNAL_IP>`
- 13-digit NVIDIA GPU hardware serial numbers -> `<REDACTED_GPU_SERIAL>`
- Local workstation and `/tmp` scratch paths -> `<REDACTED_WORKSTATION_PATH>` / `<REDACTED_SCRATCH_DIR>`
