VERSION ?= 0.1.0

# Optional local settings (TRIG_SECRET_KEY, TRIG_ADDR, …) for `make dev`.
-include .env
export

build:
	go build -ldflags "-X main.version=$(VERSION)" -o trig ./cmd/trig

# Hot-reload dev server: rebuilds and restarts on .go / template / asset changes.
dev:
	@command -v air >/dev/null || go install github.com/air-verse/air@latest
	TRIG_WEBHOOK_ALLOW_PRIVATE=$${TRIG_WEBHOOK_ALLOW_PRIVATE:-true} air -c .air.toml

test:
	go test ./...

test-pg:
	TRIG_TEST_POSTGRES="postgres://$(USER)@localhost:5432/postgres?sslmode=disable" go test -race ./internal/e2e/

.PHONY: build dev test test-pg
