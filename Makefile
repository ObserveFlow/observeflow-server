# Tool versions are pinned so results are the same on every machine.
STATICCHECK_VERSION := v0.8.2

GO      ?= go
BIN     := $(CURDIR)/bin
VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
# The race detector needs cgo and a C compiler; run `make test TESTFLAGS=` without one.
TESTFLAGS ?= -race

export PATH := $(BIN):$(PATH)

.PHONY: tools lint test test-integration build run clean

## tools: install staticcheck into ./bin
tools:
	GOBIN=$(BIN) $(GO) install honnef.co/go/tools/cmd/staticcheck@$(STATICCHECK_VERSION)

## lint: vet and staticcheck
lint:
	$(GO) vet ./...
	staticcheck ./...

## test: run unit tests (MongoDB tests are skipped unless OBSERVEFLOW_TEST_MONGO_URI is set)
test:
	$(GO) test $(TESTFLAGS) ./...

## test-integration: run every test, including the ones that need MongoDB
test-integration:
	@test -n "$(OBSERVEFLOW_TEST_MONGO_URI)" || { echo "set OBSERVEFLOW_TEST_MONGO_URI, for example mongodb://127.0.0.1:27017"; exit 1; }
	$(GO) test $(TESTFLAGS) -count=1 ./...

## build: build the service binary into ./bin/observeflow
build:
	CGO_ENABLED=0 $(GO) build -trimpath -ldflags "-s -w -X main.version=$(VERSION)" -o $(BIN)/observeflow ./cmd/observeflow

## run: build and start the service with the development config
run: build
	$(BIN)/observeflow serve -config deploy/config.dev.json

clean:
	rm -rf $(BIN)
