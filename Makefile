SHELL := /bin/bash
.SHELLFLAGS := -euo pipefail -c
.DEFAULT_GOAL := help

GO ?= go
BIN := $(CURDIR)/bin

GOOS := $(shell $(GO) env GOOS)
GOARCH := $(shell $(GO) env GOARCH)

# renovate: datasource=github-releases depName=golangci/golangci-lint
GOLANGCI_LINT_VERSION := v2.16.0
# renovate: datasource=go depName=golang.org/x/vuln
GOVULNCHECK_VERSION := v1.11.0
# v1.7.12 rejects the ubuntu-26.04 runner label, so the workflows stay on ubuntu-24.04.
# renovate: datasource=go depName=github.com/rhysd/actionlint
ACTIONLINT_VERSION := v1.7.12
SHELLCHECK_IMAGE := koalaman/shellcheck:v0.12.0@sha256:58f379f5dc85dd049c9795f66706745f7cf9c8638f5149f4a5b87c0d42de4149

GOLANGCI_LINT := $(BIN)/golangci-lint-$(GOLANGCI_LINT_VERSION)

# PostgreSQL major of the integration tests: 18 or 19.
PG_MAJOR ?= 18
POSTGRES18_IMAGE := postgres:18.7-trixie@sha256:64c8b0d31e4ab6ea665e8426ea406a94bf52de3c05b3a4a8bf713704eefa9328
POSTGRES19_IMAGE := postgres:19.0-trixie@sha256:4ea94de574c17f0372722806c949757050fbb1cd7648410fe45d6bba275cc00e
POSTGRES_IMAGE ?= $(POSTGRES$(PG_MAJOR)_IMAGE)
ifeq ($(POSTGRES_IMAGE),)
$(error PG_MAJOR must be 18 or 19, not "$(PG_MAJOR)")
endif

.PHONY: help
help: ## Show the available targets
	@awk 'BEGIN {FS = ":.*## "} /^[a-zA-Z0-9_%-]+:.*## / {printf "  %-16s %s\n", $$1, $$2}' $(MAKEFILE_LIST)
	@printf '  %-16s %s\n' 'PG_MAJOR=18|19' 'PostgreSQL image of test-integration'

.PHONY: build
build: ## Compile every package
	$(GO) build ./...

.PHONY: test
test: ## Run unit tests with the race detector
	$(GO) test -race -count=1 ./...

.PHONY: test-integration
test-integration: ## Run unit and integration tests with the race detector (needs Docker)
	POSTGRES_IMAGE=$(POSTGRES_IMAGE) $(GO) test -race -count=1 -tags integration ./...

.PHONY: lint
lint: $(GOLANGCI_LINT) ## Check go.mod is tidy, run linters and the vulnerability scan
	$(GO) mod tidy -diff
	$(GOLANGCI_LINT) config verify
	$(GOLANGCI_LINT) run ./...
	$(GO) run github.com/rhysd/actionlint/cmd/actionlint@$(ACTIONLINT_VERSION)
	docker run --rm -v "$(CURDIR):/mnt:ro" -w /mnt $(SHELLCHECK_IMAGE) hack/*.sh
	$(GO) run golang.org/x/vuln/cmd/govulncheck@$(GOVULNCHECK_VERSION) -tags integration ./...

.PHONY: generate
generate: ## Regenerate docs/self-metrics.md
	@mkdir -p $(BIN) docs && $(GO) run ./selfmetrics/gen > $(BIN)/self-metrics.md && mv $(BIN)/self-metrics.md docs/self-metrics.md

.PHONY: fmt
fmt: $(GOLANGCI_LINT) ## Format the code
	$(GOLANGCI_LINT) fmt

GOLANGCI_LINT_RELEASE := https://github.com/golangci/golangci-lint/releases/download/$(GOLANGCI_LINT_VERSION)
GOLANGCI_LINT_ASSET := golangci-lint-$(GOLANGCI_LINT_VERSION:v%=%)-$(GOOS)-$(GOARCH)

$(GOLANGCI_LINT):
	hack/fetch-tool.sh $(GOLANGCI_LINT_RELEASE)/$(GOLANGCI_LINT_ASSET).tar.gz \
		$(GOLANGCI_LINT_RELEASE)/golangci-lint-$(GOLANGCI_LINT_VERSION:v%=%)-checksums.txt \
		$@ $(GOLANGCI_LINT_ASSET)/golangci-lint
