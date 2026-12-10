LOCAL_BIN := $(CURDIR)/bin
GOLANGCI_LINT_VERSION := v2.15.0
GOLANGCI_LINT := $(LOCAL_BIN)/golangci-lint-$(GOLANGCI_LINT_VERSION)
DATABASE_URL ?= postgres://feed:feed@localhost:5437/feed?sslmode=disable

.PHONY: run build test lint migrate-up migrate-down tidy jet-db jet-generate jet-check

# Запуск сервиса на хосте
run:
	go run ./cmd/feed

# Сборка сервиса
build:
	go build ./...

# Запуск unit/API тестов
test:
	go test -race ./...

# Проверка линтером
lint: $(GOLANGCI_LINT)
	$(GOLANGCI_LINT) run

# Миграции через parker (goose внутри бинарника feed)
migrate-up:
	go run ./cmd/feed migrate --dir migrations --dsn "$(DATABASE_URL)" up

# Откатить миграцию
migrate-down:
	go run ./cmd/feed migrate --dir migrations --dsn "$(DATABASE_URL)" down

# Обновление go mod
tidy:
	go mod tidy

$(GOLANGCI_LINT):
	GOBIN="$(LOCAL_BIN)" go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION)
	mv "$(LOCAL_BIN)/golangci-lint" "$@"

# Выделенная PostgreSQL 17 для генерации схемы Feed.
jet-db:
	docker compose -f compose.jet.yaml up -d --wait
	@go run ./internal/cmd/jetdb

jet-generate:
	@sh scripts/jet.sh generate

jet-check:
	@sh scripts/jet.sh check

.PHONY: docker-context-check

docker-context-check:
	@sh tests/contract/docker_context_test.sh
