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

.DEFAULT_GOAL := check
.NOTPARALLEL:

VERSION    ?= $(shell tr -d '[:space:]' < VERSION 2>/dev/null || echo 0.3.0)
GIT_COMMIT := $(shell if [ -f SOURCE_COMMIT ]; then tr -d '[:space:]' < SOURCE_COMMIT; elif top="$$(git rev-parse --show-toplevel 2>/dev/null)" && [ -n "$$top" ] && [ "$$(cd "$$top" 2>/dev/null && pwd -P)" = "$$(pwd -P)" ]; then git log -n 1 --format=%h --abbrev=12 -- cmd pkg third_party Dockerfile go.mod go.sum ':(exclude)third_party/ai-dynamo-snapshot/agent/cmd/cuinterpose/rust/gpu-tests' ':(exclude)*_test.go' 2>/dev/null || git rev-parse --short=12 HEAD 2>/dev/null || echo unknown; else echo unknown; fi)
GOARCH     ?= amd64
IMAGE_REPO ?= us-central1-docker.pkg.dev/my-project/gke-hibernaut/gke-hibernaut
IMAGE_TAG  ?= v$(VERSION)
HELM       ?= $(shell command -v helm 2>/dev/null || echo $(HOME)/bin/helm)

LDFLAGS := -w -s \
  -X github.com/gke-labs/hibernaut/pkg/buildinfo.Version=$(VERSION) \
  -X github.com/gke-labs/hibernaut/pkg/buildinfo.GitCommit=$(GIT_COMMIT)

.PHONY: build test cuinterpose-test gpu-tests vet fmt verify-fmt tidy verify-tidy helm-lint render-manifests verify-manifests \
        verify-compliance customer-bundle set-version docker-build clean check

build:
	mkdir -p "$(CURDIR)/bin"
	CGO_ENABLED=0 GOOS=linux GOARCH=$(GOARCH) go build -ldflags="$(LDFLAGS)" -o "$(CURDIR)/bin/hibernaut-controller" ./cmd/hibernaut-controller
	CGO_ENABLED=0 GOOS=linux GOARCH=$(GOARCH) go build -ldflags="$(LDFLAGS)" -o "$(CURDIR)/bin/hibernaut-agent" ./cmd/hibernaut-agent
	CGO_ENABLED=0 GOOS=linux GOARCH=$(GOARCH) go build -ldflags="$(LDFLAGS)" -o "$(CURDIR)/bin/hibernaut-gzip" ./cmd/hibernaut-gzip
	$(MAKE) -C third_party/ai-dynamo-snapshot/agent build GOARCH="$(GOARCH)" OUT_DIR="$(CURDIR)/bin"

test:
	go test -race ./...
	$(MAKE) -C third_party/ai-dynamo-snapshot/api test
	$(MAKE) -C third_party/ai-dynamo-snapshot/agent test
	python3 -B hack/collect_debug_test.py
	env -u GCP_PROJECT python3 -B hack/chart_template_test.py

cuinterpose-test:
	@if command -v cargo >/dev/null 2>&1; then \
		if command -v cbindgen >/dev/null 2>&1 && [ -x "$${FRONTEND_CC:-/opt/gcc-15/bin/gcc}" ] && [ -f "$${CUDA_INCLUDE:-/opt/cuda/include}/cuda.h" ]; then \
			$(MAKE) -C third_party/ai-dynamo-snapshot/agent/cmd/cuinterpose test-native; \
		elif [ -f third_party/ai-dynamo-snapshot/agent/cmd/cuinterpose/build/libcuinterpose.so ] && [ -f third_party/ai-dynamo-snapshot/agent/cmd/cuinterpose/build/libcuinterpose_core.so ]; then \
			(cd third_party/ai-dynamo-snapshot/agent/cmd/cuinterpose/rust && cargo test --locked --workspace --exclude cuinterpose-gpu-tests); \
		else \
			(cd third_party/ai-dynamo-snapshot/agent/cmd/cuinterpose/rust && cargo test --locked --workspace --exclude cuinterpose-gpu-tests --exclude cuinterpose-launch); \
		fi; \
	else \
		echo "[SKIP] cargo not installed on host; run in Docker cuinterpose-builder"; \
	fi

gpu-tests:
	$(MAKE) -C third_party/ai-dynamo-snapshot/agent/cmd/cuinterpose gpu-tests

vet:
	go vet ./...
	(cd third_party/ai-dynamo-snapshot/api && go vet ./...)
	(cd third_party/ai-dynamo-snapshot/agent && go vet ./...)

fmt:
	gofmt -w ./cmd ./pkg
	$(MAKE) -C third_party/ai-dynamo-snapshot/api fmt
	$(MAKE) -C third_party/ai-dynamo-snapshot/agent fmt

verify-fmt:
	@unfmt="$$(gofmt -l ./cmd ./pkg ./third_party/ai-dynamo-snapshot/api ./third_party/ai-dynamo-snapshot/agent)"; \
	if [ -n "$$unfmt" ]; then \
		echo "ERROR: unformatted Go files (run 'make fmt'):" >&2; \
		echo "$$unfmt" >&2; \
		exit 1; \
	fi

tidy:
	GOWORK=off go mod tidy
	$(MAKE) -C third_party/ai-dynamo-snapshot/api tidy
	$(MAKE) -C third_party/ai-dynamo-snapshot/agent tidy
	go work sync

verify-tidy:
	GOWORK=off go mod tidy -diff
	(cd third_party/ai-dynamo-snapshot/api && GOWORK=off go mod tidy -diff)
	(cd third_party/ai-dynamo-snapshot/agent && GOWORK=off go mod tidy -diff)

helm-lint:
	$(HELM) lint --strict --set image.repository=example.pkg.dev/lint-project/gke-hibernaut/gke-hibernaut --set image.digest=sha256:0000000000000000000000000000000000000000000000000000000000000000 --set gcs.bucket=lint-placeholder-bucket deploy/charts/gke-hibernaut

render-manifests:
	HELM="$(HELM)" bash hack/render-manifests.sh

verify-manifests:
	HELM="$(HELM)" bash hack/render-manifests.sh --check

verify-compliance:
	env -u GCP_PROJECT bash hack/verify-compliance.sh

customer-bundle:
	HELM="$(HELM)" bash hack/build-customer-bundle.sh

set-version:
	@test -n "$(NEW_VERSION)" || (echo "Usage: make set-version NEW_VERSION=x.y.z" >&2; exit 1)
	HELM="$(HELM)" bash hack/set-version.sh "$(NEW_VERSION)"

docker-build:
	DOCKER_BUILDKIT=1 docker build \
	  --platform linux/amd64 \
	  --target runtime \
	  --build-arg "VERSION=$(VERSION)" \
	  --build-arg "GIT_COMMIT=$(GIT_COMMIT)" \
	  -t "$(IMAGE_REPO):$(IMAGE_TAG)" \
	  .

clean:
	rm -rf bin dist .agent-bundle

check: test cuinterpose-test verify-fmt verify-tidy vet helm-lint verify-manifests verify-compliance
