# golphin — build, test, and run the example local stack (PostgreSQL + Kafka +
# schema registry + Redis + LocalStack) together with its 7 deployments
# (api, worker, snapshot, internalizer, event-relay, snapshot-relay, projection).
#
#   make run     → bring up the infra and run all 7 apps (the whole stack)
#   make up      → only start the infra
#   make run-api → run a single deployment in the foreground

SHELL      := /bin/bash
COMPOSE    := docker-compose.yml
BIN        := bin
APPS       := api worker snapshot internalizer event-relay snapshot-relay projection

# Datadog opt-in env for local runs (any non-empty value enables tracing via
# example/internal/observability; set empty to disable: make run DD_ENV=)
DD_ENV     ?= dev

# Where `make monitoring` writes the rendered Datadog JSON (one subdir per app).
MONITORING_OUT ?= dashboards

.DEFAULT_GOAL := help

# config-path for a given app (relative to the module root)
config = cmd/$(1)/config.yaml

.PHONY: help up infra down down-all logs build test fmt vet run \
        run-api run-worker run-snapshot run-internalizer \
        run-event-relay run-snapshot-relay run-projection apps stop clean \
        monitoring monitoring-apply

help: ## Show this help
	@awk 'BEGIN {FS = ":.*?## "} /^[a-zA-Z_-]+:.*?## / {printf "  \033[36m%-16s\033[0m %s\n", $$1, $$2}' $(MAKEFILE_LIST)

up: infra ## (alias) start the local infra

infra: ## Start PostgreSQL + Kafka + schema registry + Redis, waiting for health
	docker-compose -f $(COMPOSE) up -d --wait
	@echo "✓ infra up — giving the broker entrypoint a moment to create Kafka topics"
	@sleep 5

down: ## Stop the local infra (keeps volumes)
	docker-compose -f $(COMPOSE) down

down-all: ## Stop the local infra and delete volumes
	docker-compose -f $(COMPOSE) down -v

logs: ## Tail the infra logs
	docker-compose -f $(COMPOSE) logs -f

build: ## Build the 7 apps into the bin/ directory
	@mkdir -p $(BIN)
	@for app in $(APPS); do \
		printf '  building %s\n' "$$app"; \
		go build -o "$(BIN)/$$app" "./cmd/$$app" || exit 1; \
	done

test: ## Run the Go test suite
	go test ./...

fmt: ## Format Go code
	gofmt -w .

vet: ## Vet Go code
	go vet ./...

run-api: ## Run the api deployment (foreground)
	DD_ENV=$(DD_ENV) GOLPHIN_CONFIG=$(call config,api) go run ./cmd/api

run-worker: ## Run the worker deployment (foreground)
	DD_ENV=$(DD_ENV) GOLPHIN_CONFIG=$(call config,worker) go run ./cmd/worker

run-snapshot: ## Run the snapshot deployment (foreground)
	DD_ENV=$(DD_ENV) GOLPHIN_CONFIG=$(call config,snapshot) go run ./cmd/snapshot

run-internalizer: ## Run the internalizer deployment (foreground)
	DD_ENV=$(DD_ENV) GOLPHIN_CONFIG=$(call config,internalizer) go run ./cmd/internalizer

run-event-relay: ## Run the event-relay deployment (foreground)
	DD_ENV=$(DD_ENV) GOLPHIN_CONFIG=$(call config,event-relay) go run ./cmd/event-relay

run-snapshot-relay: ## Run the snapshot-relay deployment (foreground)
	DD_ENV=$(DD_ENV) GOLPHIN_CONFIG=$(call config,snapshot-relay) go run ./cmd/snapshot-relay

run-projection: ## Run the projection deployment (foreground)
	DD_ENV=$(DD_ENV) GOLPHIN_CONFIG=$(call config,projection) go run ./cmd/projection

monitoring: ## Render Datadog dashboards + monitors for every deployment
	@mkdir -p $(MONITORING_OUT)
	@for app in $(APPS); do \
		printf '  monitoring %s\n' "$$app"; \
		go run github.com/gustavogitzel/golphin/cmd/monitoring \
			-service "$$app" -out "$(MONITORING_OUT)/$$app" "./cmd/$$app" || exit 1; \
	done

monitoring-apply: ## Render + apply dashboards + monitors to Datadog (reads DD_API_KEY + DD_APP_KEY from .env)
	@set -a && . ./.env && set +a; \
	for app in $(APPS); do \
		printf '  applying %s\n' "$$app"; \
		go run github.com/gustavogitzel/golphin/cmd/monitoring \
			-service "$$app" -apply "./cmd/$$app" || exit 1; \
	done

apps: build ## Run all 7 apps concurrently (foreground; Ctrl+C stops all)
	@echo "starting $(APPS)..."
	@set -m; \
		DD_ENV=$(DD_ENV) GOLPHIN_CONFIG=$(call config,api)            "$(CURDIR)/$(BIN)/api" &            PIDS="$$!"; \
		DD_ENV=$(DD_ENV) GOLPHIN_CONFIG=$(call config,worker)         "$(CURDIR)/$(BIN)/worker" &         PIDS="$$PIDS $$!"; \
		DD_ENV=$(DD_ENV) GOLPHIN_CONFIG=$(call config,snapshot)       "$(CURDIR)/$(BIN)/snapshot" &       PIDS="$$PIDS $$!"; \
		DD_ENV=$(DD_ENV) GOLPHIN_CONFIG=$(call config,internalizer)   "$(CURDIR)/$(BIN)/internalizer" &   PIDS="$$PIDS $$!"; \
		DD_ENV=$(DD_ENV) GOLPHIN_CONFIG=$(call config,event-relay)    "$(CURDIR)/$(BIN)/event-relay" &    PIDS="$$PIDS $$!"; \
		DD_ENV=$(DD_ENV) GOLPHIN_CONFIG=$(call config,snapshot-relay) "$(CURDIR)/$(BIN)/snapshot-relay" & PIDS="$$PIDS $$!"; \
		DD_ENV=$(DD_ENV) GOLPHIN_CONFIG=$(call config,projection)     "$(CURDIR)/$(BIN)/projection" &     PIDS="$$PIDS $$!"; \
		trap 'kill $$PIDS 2>/dev/null' INT TERM; \
		wait

run: infra apps ## Bring up the infra + build + run all 7 apps (the whole stack)

stop: ## Stop the apps and the infra
	@-pkill -f "$(CURDIR)/$(BIN)/" 2>/dev/null || true
	docker-compose -f $(COMPOSE) down

clean: down-all ## Stop infra, delete volumes, remove binaries
	@rm -rf $(BIN)
