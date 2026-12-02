## Summary

<!-- Describe what this pull request changes and why. -->

## Related Issues

<!-- Link related GitHub issues, e.g. Fixes #123. -->

## Verification

- [ ] Ran `GOTOOLCHAIN=auto make check` locally (includes `verify-fmt`, `verify-tidy`, `vet`, `-race` Go tests, Helm lint, manifest parity, and `hack/verify-compliance.sh`).
- [ ] New first-party source, YAML, Python, and shell files start with the Apache 2.0 license header, and docs use ASCII hyphens only (no em dashes or en dashes).
- [ ] Updated documentation and tests where behavior or Helm values changed (and ran `hack/render-manifests.sh` if chart templates changed).
- [ ] Verified no credentials, raw checkpoint artifacts, or private hostnames are included in this pull request.
- [ ] Signed the [Google Contributor License Agreement (CLA)](https://cla.developers.google.com/).
