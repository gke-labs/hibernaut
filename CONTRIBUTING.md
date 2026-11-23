# How to Contribute

> **Early Evaluation Notice:** This is not an officially supported Google product. GKE Hibernaut (`v0.1.1`) is an experimental open-source project intended for evaluation and non-production-critical workloads; it is not intended for production-critical use and is provided "AS IS" without warranties or SLAs under the Apache 2.0 License. External pull requests are closed during this initial evaluation phase. Send bug reports and technical questions to Adam Galczynski (`adamgalczynski@google.com`), attaching sanitized [`hack/collect-debug.sh`](./hack/collect-debug.sh) bundles only (never raw snapshots, memory dumps, or credentials), and report suspected security vulnerabilities exclusively via <https://g.co/vulnz> as described in [`SECURITY.md`](./SECURITY.md).

Once the repository opens for external pull requests, contributions will follow the standard Google Open Source process below.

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

## Contribution Process

### Code Reviews

All submissions, including submissions by project members, require review. Prior
to opening a change or pull request, run the local verification suite:

```bash
make check
```

This runs unit tests with the race detector across root packages (`./cmd/...`,
`./pkg/...`) and `./third_party/ai-dynamo-snapshot/...`, lints
`./deploy/charts/gke-hibernaut`, verifies that `./deploy/manifests/` is in sync
with the Helm chart, and validates license headers and repository hygiene.
