.PHONY: up down build logs migrate test clean help

# Default target
.DEFAULT_GOAL := help

## up: Start all services with Docker Compose
up:
	@echo "Starting services..."
	docker compose up -d --build
	@echo "Services started. Waiting for health checks..."
	@sleep 5
	@docker compose ps

## down: Stop all services and remove volumes
down:
	@echo "Stopping services..."
	docker compose down -v

## logs: Follow logs from all services
logs:
	docker compose logs -f

## logs-api: Follow API logs
logs-api:
	docker compose logs -f api

## logs-worker: Follow Worker logs
logs-worker:
	docker compose logs -f worker

## logs-observer: Follow Observer logs
logs-observer:
	docker compose logs -f observer

## ps: Show running services
ps:
	docker compose ps

## build: Build binaries locally
build:
	@echo "Building binaries..."
	@mkdir -p bin
	go build -o bin/api ./cmd/api
	go build -o bin/worker ./cmd/worker
	go build -o bin/observer ./cmd/observer
	@echo "Binaries built in ./bin/"

## migrate: Run database migrations
migrate:
	@echo "Running migrations..."
	docker compose exec postgres psql -U postgres -d jobscheduler -f /docker-entrypoint-initdb.d/init.sql
	@echo "Migrations complete"

## test: Run tests
test:
	go test -v -race -coverprofile=coverage.out ./...

## test-coverage: Run tests and show coverage
test-coverage: test
	go tool cover -html=coverage.out

## clean: Remove built binaries and coverage files
clean:
	@echo "Cleaning up..."
	rm -rf bin/
	rm -f coverage.out
	@echo "Clean complete"

## restart: Restart all services
restart: down up

## scale-workers: Scale worker service (usage: make scale-workers N=5)
scale-workers:
	docker compose up -d --scale worker=$(N)

## help: Show this help message
help:
	@echo "Available targets:"
	@sed -n 's/^##//p' ${MAKEFILE_LIST} | column -t -s ':' | sed -e 's/^/ /'
