# How to Contribute

This is not an officially supported Google product.

We welcome bug reports, documentation fixes, and code contributions. This guide explains how to report issues, set up a development environment, verify a change locally, and submit it for review.

## Before You Begin

### Sign our Contributor License Agreement

Contributions to this project must be accompanied by a
[Contributor License Agreement](https://cla.developers.google.com/about) (CLA).
You (or your employer) retain the copyright to your contribution; this simply
gives us permission to use and redistribute your contributions as part of the
project.

If you or your current employer have already signed the Google CLA (even if it
was for a different project), you probably don't need to do it again.

Visit <https://cla.developers.google.com/> to see your current agreements or to
sign a new one.

### Review our Community Guidelines

This project follows
[Google's Open Source Community Guidelines](https://opensource.google/conduct/).

## Ways to Contribute

- **Report a bug or ask a question:** Open a [GitHub issue](https://github.com/gke-labs/hibernaut/issues). Attach a sanitized [`hack/collect-debug.sh`](./hack/collect-debug.sh) bundle if it helps, and never attach raw snapshots, memory dumps, or credentials.
- **Report a security vulnerability:** Use <https://g.co/vulnz>, not GitHub issues. See [`SECURITY.md`](./SECURITY.md).
- **Propose a change:** For a larger change, open an issue first to discuss the approach, then open a pull request. See [How Changes Reach This Repository](#how-changes-reach-this-repository) for how pull requests are reviewed and shipped.

## Development Environment

- Go 1.27.5, as declared in `go.mod`. With `GOTOOLCHAIN=auto`, the `go` command downloads the matching toolchain.
- Helm 3.14 or later.
- Python 3 with PyYAML, for the chart tests and repository checks in `hack/`.
- GNU `make`.
- Optional: a Rust toolchain (`cargo`) for the `CuInterpose` unit tests, Docker 24 or later with BuildKit for `make docker-build`, and a GPU host with an NVIDIA R580 or later driver for `make gpu-tests`.

## How Changes Reach This Repository

Hibernaut is developed in an internal repository and exported to GitHub at each release. Each release lands on `main` as one linear, squashed fast-forward commit titled `Hibernaut vX.Y.Z` (never force-pushed). The commit body and the root `SOURCE_COMMIT` file record the 12-character source revision used to build it. GitHub publishes each release with an annotated `vX.Y.Z` tag and a GitHub Release.

- **External pull requests:** Pull requests are reviewed on GitHub after Google CLA verification, rather than merged directly on GitHub. When accepted, a maintainer applies the change upstream with a `Co-authored-by:` trailer, includes it in the next release export, and closes the pull request with a link to the release that contains it.
- **Dependabot pull requests:** Dependabot is configured in [`.github/dependabot.yml`](./.github/dependabot.yml) to check Go modules (`gomod`), Rust crates (`cargo`), and Docker base images (`docker`) monthly with a 7-day cooldown, and GitHub Actions (`github-actions`) weekly with a 7-day cooldown. Updates are batched, verified, and applied upstream, the GitHub pull request is closed, and the updated versions ship in the next release. A closed, unmerged Dependabot pull request does not mean the update was rejected; see [`CHANGELOG.md`](./CHANGELOG.md) for shipped versions.
- **Pre-release verification:** Every release is checked with automated CI ([`.github/workflows/ci.yml`](./.github/workflows/ci.yml), running the Go, repository/compliance, and Helm verification subsets: Go build/vet/`-race` tests, Helm lint, manifest parity, compliance checks, `zizmor`, and `.git`-free archive verification; `CuInterpose` Rust tests run inside the Docker build rather than on the CI runner) plus single-digest live verification and soak testing on GKE Standard (summarized in [`CHANGELOG.md`](./CHANGELOG.md) and the release notes).

See [`MAINTAINERS.md`](./MAINTAINERS.md) for the current list of active maintainers.

### Local Verification

Before you open a pull request, run the local verification suite:

```bash
GOTOOLCHAIN=auto make check
```

This runs:

- `make verify-fmt` (`gofmt` parity across `./cmd`, `./pkg`, and `./third_party/ai-dynamo-snapshot/{api,agent}`).
- `make verify-tidy` (`GOWORK=off go mod tidy -diff` across all three Go modules).
- `make vet` across all three Go modules.
- Go unit tests with `-race` across `./cmd/...`, `./pkg/...`, and `./third_party/ai-dynamo-snapshot/...`, plus `hack/collect_debug_test.py`, `hack/chart_template_test.py`, and `test/live/single_digest_gates_test.py`.
- The `CuInterpose` Rust tests when `cargo` is installed.
- `helm lint --strict` on `./deploy/charts/gke-hibernaut`, manifest parity (`./deploy/manifests/` vs. Helm chart), and license header, workflow security, and repository hygiene checks in [`hack/verify-compliance.sh`](./hack/verify-compliance.sh).

### Continuous Integration Expectations

Pull requests and pushes to `main` run [`.github/workflows/ci.yml`](./.github/workflows/ci.yml) on `ubuntu-24.04` with read-only `GITHUB_TOKEN` permissions (`contents: read`) and GitHub-owned actions pinned to 40-hex commit SHAs:

- **`go`:** Runs `make verify-fmt verify-tidy vet`, `go mod verify`, `go build ./...`, `make build` (asserting stamped `--version` output), and `go test -race -count=1 -json` across all three Go modules gated by [`hack/check-go-test-skips.py`](./hack/check-go-test-skips.py) so unexpected or missing-tool skips fail CI.
- **`repo`:** Runs `make helm-lint verify-manifests verify-compliance`, audits GitHub Actions workflows and Dependabot config with `zizmor --pedantic` (online with `GH_TOKEN` on non-pull-request events, `--offline --pedantic` on pull requests), and builds/verifies a `.git`-free release archive via [`hack/build-customer-bundle.sh`](./hack/build-customer-bundle.sh).
- **`helm-compat`:** Runs `helm lint --strict` and `hack/chart_template_test.py` on the documented minimum Helm version (`v3.14.4`) to preserve cross-version Helm and `values.schema.json` compatibility.

### Go Module Scope (`pkg/` Is Not a Public Import API)

Although this repository declares module `github.com/gke-labs/hibernaut`, packages under `pkg/` are internal implementation packages for the `hibernaut-controller` and `hibernaut-agent` binaries and are **not** a supported public Go import API. Exported symbols and package layouts under `pkg/` may change without deprecation notices between releases.

### `SOURCE_COMMIT` Provenance (Git Checkouts vs. Source Archives)

`Makefile` and `cloudbuild.yaml` stamp `pkg/buildinfo.GitCommit` into built binaries:

- **In a `.git`-free release source archive:** Both `Makefile` and `cloudbuild.yaml` read the 12-hex commit SHA from the root `SOURCE_COMMIT` file generated by `hack/build-customer-bundle.sh` (derived from the latest commit touching compiled binary inputs: `cmd`, `pkg`, `third_party`, `Dockerfile`, `go.mod`, and `go.sum`, excluding `*_test.go` and `gpu-tests`).
- **In a Git checkout (without a root `SOURCE_COMMIT` file):** `Makefile` derives the 12-hex SHA from that same compiled-input pathspec (falling back to `HEAD` or `unknown`), while `cloudbuild.yaml` resolves `_GIT_COMMIT`, then `${SHORT_SHA}`, then `SOURCE_COMMIT`, then `git rev-parse --short=12 HEAD`. Local unstamped `go run` / `go build` invocations report `Version=dev` and `GitCommit=unknown`.

### Documentation Changes

- Use ASCII hyphens only. The compliance check rejects em dashes and en dashes.
- Start every source, shell, Python, and YAML file (including `.github/` workflow and issue templates) with the Apache 2.0 license header.
- Keep the version strings that [`hack/set-version.sh`](./hack/set-version.sh) updates, including pinned `git clone --branch` release commands, `image.tag` examples, and versioned headings in `README.md`, `docs/`, and `examples/README.md`. Run `make check` to confirm that they still match.
- Use relative links between documents, and keep existing section headings stable so that links to them keep working.
