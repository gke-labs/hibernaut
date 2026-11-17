# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# Modifications Copyright 2026 Google LLC
# SPDX-License-Identifier: Apache-2.0

.DEFAULT_GOAL := build
.PHONY: build go-build cuinterpose-build cuinterpose-test cuda-checkpoint-helper \
        test vet fmt tidy pagebroker-generate pagebroker-check-generated

GOARCH    ?= amd64
CUDA_ROOT ?= /usr/local/cuda
OUT_DIR   ?= $(CURDIR)/bin

build: go-build

go-build:
	mkdir -p "$(OUT_DIR)"
	CGO_ENABLED=0 GOOS=linux GOARCH=$(GOARCH) go build -ldflags="-w -s" -o "$(OUT_DIR)/nsrestore" ./cmd/nsrestore
	CGO_ENABLED=0 GOOS=linux GOARCH=$(GOARCH) go build -ldflags="-w -s" -o "$(OUT_DIR)/snapshot-restore-proxy" ./cmd/snapshot-restore-proxy

cuinterpose-build:
	$(MAKE) -C cmd/cuinterpose build

cuinterpose-test:
	$(MAKE) -C cmd/cuinterpose test

cuda-checkpoint-helper:
	$(MAKE) -C cmd/cuda-checkpoint-helper helper CUDA_ROOT=$(CUDA_ROOT)
	mkdir -p "$(OUT_DIR)"
	cp cmd/cuda-checkpoint-helper/bin/cuda-checkpoint-helper "$(OUT_DIR)/"

test:
	go test -race ./...

vet:
	go vet ./...

fmt:
	gofmt -w .

tidy:
	go mod tidy

pagebroker-generate:
	go generate ./internal/pagebroker

pagebroker-check-generated: pagebroker-generate
	git diff --exit-code -- internal/pagebroker/pagebroker.pb.go
