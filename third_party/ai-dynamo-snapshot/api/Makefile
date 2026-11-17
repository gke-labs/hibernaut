# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# Modifications Copyright 2026 Google LLC
# SPDX-License-Identifier: Apache-2.0

.DEFAULT_GOAL := test
.PHONY: fmt tidy test

fmt:
	gofmt -w .

tidy:
	go mod tidy

test:
	go test -race ./...
