GO ?= go
GOLANGCI_LINT ?= golangci-lint

.PHONY: tidy fmt lint lint-fix test check

tidy:
	$(GO) mod tidy

fmt:
	$(GOLANGCI_LINT) fmt

lint:
	$(GOLANGCI_LINT) run ./...

lint-fix:
	$(GOLANGCI_LINT) run --fix ./...

test:
	$(GO) test ./...

check: tidy lint test
