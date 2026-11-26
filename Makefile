DB_URL ?= postgres://df:df@localhost:5432/durableflow?sslmode=disable
COMPOSE := docker compose -f deploy/docker-compose.yml
export PATH := $(PATH):$(shell go env GOPATH)/bin

# Pinned so `make gen` output is identical locally and in CI.
BUF_VERSION            := v1.75.0
PROTOC_GEN_GO_VERSION  := v1.36.12
CONNECT_GEN_VERSION    := v1.21.1
SQLC_VERSION           := v1.31.1
GOOSE_VERSION          := v3.30.1
GOLANGCI_LINT_VERSION  := v2.15.0

.PHONY: up up-obs down gen gen-check migrate build server test test-short e2e chaos chaos-short chaos-down lint tools dashboards

up:         ; $(COMPOSE) --profile ui up -d --build
up-obs:     ; OTEL_EXPORTER_OTLP_ENDPOINT=http://jaeger:4318 $(COMPOSE) --profile ui --profile observability up -d --build
down:       ; $(COMPOSE) --profile ui --profile observability down
dashboards: ; python3 deploy/grafana/gen_dashboards.py
gen:        ; buf generate && sqlc generate
migrate:    ; goose -dir internal/persistence/migrations postgres "$(DB_URL)" up
build:      ; go build -o bin/ ./cmd/...
test:       ; go test -race ./...
test-short: ; go test -race -short ./...
e2e:        ; go test -race -count=1 -v ./test/e2e/...
chaos:      ; go run ./test/chaos --minutes 30
chaos-short: ; go run ./test/chaos --minutes 3
chaos-down: ; $(COMPOSE) -p durableflow-chaos -f deploy/docker-compose.chaos.yml down -v
lint:       ; golangci-lint run ./... && golangci-lint run --build-tags chaos ./internal/... && buf lint

# Run the server against the Compose Postgres (`make up` first).
server:
	DF_DB_URL="$(DB_URL)" DF_LOG_LEVEL=debug go run ./cmd/dfserver

# Fails if generated code is stale (run in CI).
gen-check: gen
	@git diff --exit-code -- gen internal/persistence/db || \
		(echo "generated code is out of date: run 'make gen' and commit" && exit 1)
	@test -z "$$(git status --porcelain -- gen internal/persistence/db)" || \
		(echo "untracked generated files: run 'make gen' and commit" && exit 1)

tools:
	go install github.com/bufbuild/buf/cmd/buf@$(BUF_VERSION)
	go install google.golang.org/protobuf/cmd/protoc-gen-go@$(PROTOC_GEN_GO_VERSION)
	go install connectrpc.com/connect/cmd/protoc-gen-connect-go@$(CONNECT_GEN_VERSION)
	go install github.com/sqlc-dev/sqlc/cmd/sqlc@$(SQLC_VERSION)
	go install github.com/pressly/goose/v3/cmd/goose@$(GOOSE_VERSION)
	go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION)
