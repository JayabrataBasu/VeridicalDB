# VeridicalDB Makefile: "make help" lists the targets.

BIN=veridicaldb
# The version of the last tag, with the number of commits since.
VERSION?=$(shell git describe --tags --always --dirty 2>/dev/null || echo dev)

# Version metadata injected into internal/build at link time.
BUILD_PKG=github.com/JayabrataBasu/VeridicalDB/internal/build
GIT_COMMIT=$(shell git rev-parse --short HEAD 2>/dev/null || echo unknown)
BUILD_DATE=$(shell date -u +"%Y-%m-%dT%H:%M:%SZ")
LDFLAGS=-ldflags "-X $(BUILD_PKG).Version=$(VERSION) -X $(BUILD_PKG).Commit=$(GIT_COMMIT) -X $(BUILD_PKG).Date=$(BUILD_DATE)"

.PHONY: all build release-local docker test test-coverage test-clients clean install run serve init fmt lint help deps dev dev-setup version \
	smoke-test stress-test stress-test-quick stress-test-full \
	phase3-benchmark phase3-benchmark-quick phase3-regression-gate phase3-regression-gate-quick

all: build

build:
	go build $(LDFLAGS) -o build/$(BIN) ./cmd/veridicaldb

# Packages for every platform, in build/release
release-local:
	./scripts/release.sh $(VERSION)

docker:
	docker build -t veridicaldb:$(VERSION) \
		--build-arg VERSION=$(VERSION) --build-arg COMMIT=$(GIT_COMMIT) --build-arg DATE=$(BUILD_DATE) .

# Where instruments may install binaries (for go install)
GOBIN := $(shell go env GOBIN)
GOPATH := $(shell go env GOPATH)
GOLANGCI_BIN := $(if $(GOBIN),$(GOBIN)/golangci-lint,$(GOPATH)/bin/golangci-lint)

# Directories
BUILD_DIR=./build

# Run tests
test:
	@echo "Running tests..."
	go test -v -race ./...

# Run tests with coverage
test-coverage:
	@echo "Running tests with coverage..."
	go test -v -race -coverprofile=coverage.out ./...
	go tool cover -html=coverage.out -o coverage.html
	@echo "Coverage report: coverage.html"

# Run smoke tests
smoke-test: build
	@echo "Running smoke tests..."
	./scripts/smoke_test.sh

# Run PostgreSQL drivers and ORMs against a server (see the script for what it needs)
test-clients: build
	./scripts/client_test/run.sh $(BUILD_DIR)/$(BIN)

# Run stress tests
stress-test: build
	@echo "Running stress tests..."
	./scripts/stress_test.sh

stress-test-quick: build
	@echo "Running quick stress tests..."
	./scripts/stress_test.sh --quick

stress-test-full: build
	@echo "Running full stress tests..."
	./scripts/stress_test.sh --full

# Run Phase 3 benchmark baseline harness (Week 1)
phase3-benchmark: build
	@echo "Running Phase 3 benchmark harness..."
	./scripts/phase3_benchmark.sh

# Fast local benchmark sanity run
phase3-benchmark-quick: build
	@echo "Running quick Phase 3 benchmark harness..."
	./scripts/phase3_benchmark.sh --quick

# Run Phase 3 regression gate against baseline summary
# Usage:
#   make phase3-regression-gate BASELINE=.benchmarks/phase3/<ts>/summary.csv THRESHOLD=5
phase3-regression-gate: build
	@if [ -z "$(BASELINE)" ]; then \
		echo "Provide BASELINE path. Example:"; \
		echo "  make phase3-regression-gate BASELINE=.benchmarks/phase3/<ts>/summary.csv THRESHOLD=5"; \
		exit 1; \
	fi
	@echo "Running Phase 3 regression gate..."
	./scripts/phase3_regression_gate.sh \
		--baseline-summary "$(BASELINE)" \
		--threshold-percent "$(if $(THRESHOLD),$(THRESHOLD),5)" \
		$(if $(WORKLOAD_THRESHOLDS),--workload-thresholds "$(WORKLOAD_THRESHOLDS)") \
		$(if $(MAX_CV),--max-cv-percent "$(MAX_CV)") \
		$(if $(CV_MARGIN),--cv-margin-percent "$(CV_MARGIN)")

# Fast local regression gate with smaller run profile
phase3-regression-gate-quick: build
	@if [ -z "$(BASELINE)" ]; then \
		echo "Provide BASELINE path. Example:"; \
		echo "  make phase3-regression-gate-quick BASELINE=.benchmarks/phase3/<ts>/summary.csv THRESHOLD=10"; \
		exit 1; \
	fi
	@echo "Running quick Phase 3 regression gate..."
	./scripts/phase3_regression_gate.sh \
		--baseline-summary "$(BASELINE)" \
		--quick \
		--threshold-percent "$(if $(THRESHOLD),$(THRESHOLD),15)" \
		$(if $(WORKLOAD_THRESHOLDS),--workload-thresholds "$(WORKLOAD_THRESHOLDS)") \
		$(if $(MAX_CV),--max-cv-percent "$(MAX_CV)") \
		$(if $(CV_MARGIN),--cv-margin-percent "$(CV_MARGIN)")


# Clean build artifacts. Not ./data: that is a database.
clean:
	@echo "Cleaning..."
	rm -rf $(BUILD_DIR)
	rm -f coverage.out coverage.html

# Install to GOPATH/bin
install: build
	@echo "Installing..."
	cp $(BUILD_DIR)/$(BIN) $(GOPATH)/bin/

# Initialize a new database
init: build
	@echo "Initializing database..."
	$(BUILD_DIR)/$(BIN) init ./data

# Run the database
run: build
	@echo "Starting VeridicalDB..."
	$(BUILD_DIR)/$(BIN)

# Run the server
serve: build
	$(BUILD_DIR)/$(BIN) --serve

# Format code
fmt:
	@echo "Formatting code..."
	go fmt ./...

# Run linter (requires golangci-lint)
lint:
	@echo "Running linter..."
	@which golangci-lint > /dev/null || (echo "Install golangci-lint: go install github.com/golangci/golangci-lint/cmd/golangci-lint@latest" && exit 1)
	golangci-lint run ./... --timeout 10m

# Run full CI steps locally: deps, lint, vet, tests (coverage)
.PHONY: ci
ci: deps
	@echo "Running CI: lint, vet, tests..."
	@# Use golangci-lint from PATH (installed by CI action or locally)
	@if command -v golangci-lint >/dev/null 2>&1; then \
		echo "Using golangci-lint from PATH"; \
		golangci-lint run ./... --timeout 10m; \
	elif command -v $(GOLANGCI_BIN) >/dev/null 2>&1; then \
		echo "Using $(GOLANGCI_BIN)"; \
		$(GOLANGCI_BIN) run ./... --timeout 10m; \
	else \
		echo "golangci-lint not found, skipping lint step"; \
	fi
	go vet ./...
	go test ./... -v -coverprofile=coverage.out

# Download dependencies
deps:
	@echo "Downloading dependencies..."
	go mod download
	go mod tidy

# Development setup
dev-setup: deps
	@echo "Setting up development environment..."
	go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.16.0

# Run a fast pre-commit check locally (lint + quick tests)
.PHONY: pre-commit
pre-commit: fmt
	@echo "Running pre-commit checks..."
	@if command -v golangci-lint >/dev/null 2>&1; then \
		golangci-lint run ./... --timeout 3m || exit 1; \
	else \
		echo "golangci-lint not installed; run 'make dev-setup'"; exit 1; \
	fi
	go test ./... -short -timeout 5m

# Install / uninstall the git pre-commit hook
.PHONY: install-hook uninstall-hook
install-hook:
	@echo "Installing git pre-commit hook..."
	@./scripts/install-hook.sh

uninstall-hook:
	@echo "Removing git pre-commit hook..."
	@rm -f .git/hooks/pre-commit || true


# Quick development cycle
dev: fmt test build

# Show version
version:
	@echo "VeridicalDB $(VERSION)"

# Help
help:
	@echo "VeridicalDB Makefile"
	@echo ""
	@echo "Usage: make [target]"
	@echo ""
	@echo "Targets:"
	@echo "  build         Build the binary"
	@echo "  release-local Build packages for all platforms in build/release"
	@echo "  docker        Build the Docker image"
	@echo "  test          Run tests"
	@echo "  test-coverage Run tests with coverage report"
	@echo "  test-clients  Run PostgreSQL drivers and ORMs against a server"
	@echo "  smoke-test    Run the smoke test"
	@echo "  clean         Remove build artifacts (never ./data)"
	@echo "  install       Install to GOPATH/bin"
	@echo "  init          Initialize a new database in ./data"
	@echo "  run           Build and start the interactive shell"
	@echo "  serve         Build and start the server"
	@echo "  fmt           Format code"
	@echo "  lint          Run linter"
	@echo "  deps          Download dependencies"
	@echo "  dev-setup     Set up development environment"
	@echo "  dev           Format, test, and build (development cycle)"
	@echo "  phase3-benchmark        Run full Week 1 Phase 3 baseline benchmark"
	@echo "  phase3-benchmark-quick  Run quick local Phase 3 benchmark sanity check"
	@echo "  phase3-regression-gate       Compare current benchmark p95 against a baseline"
	@echo "  phase3-regression-gate-quick Quick regression gate with smaller run profile"
	@echo "  help          Show this help"
