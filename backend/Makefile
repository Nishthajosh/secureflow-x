BINARY_NAME=secureflow-server
CLI_NAME=secureflow-cli
GO=/home/oclaw/.copenclaw/go-toolchain/go/bin/go
PROTO_DIR=proto
GEN_DIR=proto/v1

.PHONY: build test run proto migrate lint clean

build:
$(GO) build -o $(BINARY_NAME) ./cmd/server
@echo "Build complete"

test:
$(GO) test -v ./...

run:
./$(BINARY_NAME) --config config.yaml

proto:
@echo "Proto generation skipped (manual stubs)"

migrate:
$(GO) run ./cmd/server --migrate-only

lint:
golangci-lint run ./... || true

clean:
rm -f $(BINARY_NAME) $(CLI_NAME)
rm -rf data/

fmt:
$(GO) fmt ./...
