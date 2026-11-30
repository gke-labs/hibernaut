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
- **Propose a change:** For a larger change, open an issue first to discuss the approach. Then send a pull request.

## Development Environment

- Go 1.27.3, as declared in `go.mod`. With `GOTOOLCHAIN=auto`, the `go` command downloads the matching toolchain.
- Helm 3.14 or later.
- Python 3 with PyYAML, for the chart tests and repository checks in `hack/`.
- GNU `make`.
- Optional: a Rust toolchain (`cargo`) for the `CuInterpose` unit tests, Docker 24 or later with BuildKit for `make docker-build`, and a GPU host with an NVIDIA R580 or later driver for `make gpu-tests`.

## Contribution Process

### Code Reviews

All submissions, including submissions by project members, require review. We
use GitHub pull requests for this purpose. Consult
[GitHub Help](https://docs.github.com/articles/about-pull-requests) for more
information on using pull requests.

### Local Verification

Before you open a pull request, run the local verification suite:

```bash
GOTOOLCHAIN=auto make check
```

This runs the Go unit tests with the race detector across `./cmd/...`, `./pkg/...`, and `./third_party/ai-dynamo-snapshot/...`, the `CuInterpose` tests when `cargo` is installed, `go vet`, `helm lint` on `./deploy/charts/gke-hibernaut`, a check that `./deploy/manifests/` matches the Helm chart, and the license header and repository hygiene checks in [`hack/verify-compliance.sh`](./hack/verify-compliance.sh).

### Documentation Changes

- Use ASCII hyphens only. The compliance check rejects em dashes and en dashes.
- Start every YAML file with the Apache 2.0 license header.
- Keep the version strings that `hack/set-version.sh` updates, such as the `image.tag` examples and versioned headings in `README.md` and `docs/quickstart.md`. Run `make check` to confirm that they still match.
- Use relative links between documents, and keep existing section headings stable so that links to them keep working.
