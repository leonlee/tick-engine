.PHONY: lint lint-slog test build

build: ## Build all packages
	go build ./...

test: ## Run all tests
	go test ./... -count=1

lint: lint-slog ## Run all lint checks

lint-slog: ## Check hot-path files for bare slog usage
	@./scripts/check-bare-slog.sh
