MODULES := ./pkg ./services/depositor ./services/publisher ./services/dashboard ./services/gateway
COMPOSE_FILE := deploy/docker-compose.yml
STACK_FILE := deploy/stack.yml
STACK_NAME ?= deposit
REGISTRY ?= 127.0.0.1:5000
GIT_SHA := $(shell git rev-parse --short=12 HEAD 2>/dev/null || echo "devbuild")
IMAGE_TAG ?= $(GIT_SHA)
SERVICE_VERSION ?= 1.0.0
SECRETS_DIR := .secrets
# Each secret is generated locally with 256 bits of randomness by `make secrets` and becomes the Docker
# secret deposit_<name>. No credential value is ever written into this repository.
SECRET_NAMES := api_key postgres_password dashboard_admin_token nats_publisher_password nats_depositor_password nats_dashboard_password
# SHA-256 of credentials that were once hardcoded in this Makefile (they remain in git history and are
# therefore public). `make secrets` refuses to continue while any secret file still holds one of them.
LEAKED_SECRET_SHA256 := 9b9ee3eb3aae5fc04b9afdd7a52b63540a068f65012cbac419be13e795bd7a5c d5a65849873b0bae1d020603f699c09597c7a784a3ccf0f8c6f6a666b5843228

LDFLAGS := -s -w \
	-X github.com/alihojaty/reliable-deposit-processor/pkg/metricsx.Revision=$(IMAGE_TAG) \
	-X github.com/alihojaty/reliable-deposit-processor/pkg/metricsx.Version=$(SERVICE_VERSION)

.PHONY: all build test lint tidy up down scale proto loadgen registry images deploy undeploy secrets rotate-secrets publisher-stats build-loadgen chaos-500k chaos-5m metrics-check

all: lint test build

build:
	@echo "==> Building all modules..."
	go build ./pkg/...
	go build -ldflags="$(LDFLAGS)" -o bin/depositor ./services/depositor/cmd/depositor
	go build -ldflags="$(LDFLAGS)" -o bin/publisher ./services/publisher/cmd/publisher
	go build -ldflags="$(LDFLAGS)" -o bin/gateway ./services/gateway/cmd/gateway
	go build -ldflags="$(LDFLAGS)" -o bin/dashboard ./services/dashboard/cmd/dashboard

proto:
	@echo "==> Generating Protobuf code..."
	protoc --go_out=. --go_opt=paths=source_relative \
	       --go-grpc_out=. --go-grpc_opt=paths=source_relative \
	       pkg/pb/deposit/v1/deposit.proto

registry:
	@if ! docker ps --format '{{.Names}}' | grep -q '^local-registry$$'; then \
	   echo "==> Starting local Docker registry (registry:2) on $(REGISTRY)..."; \
	   docker run -d --restart=always -p 5000:5000 --name local-registry registry:2 >/dev/null 2>&1 || docker start local-registry >/dev/null; \
	fi

images: registry
	@echo "==> Building and pushing images with immutable tag: $(IMAGE_TAG)"
	@for svc in depositor publisher gateway dashboard; do \
	   IMG="$(REGISTRY)/reliable-deposit-$$svc:$(IMAGE_TAG)"; \
	   echo "--- Building $$IMG ---"; \
	   docker build --build-arg GIT_REVISION=$(IMAGE_TAG) --build-arg SERVICE_VERSION=$(SERVICE_VERSION) -t "$$IMG" -f "services/$$svc/Dockerfile" .; \
	   echo "--- Pushing $$IMG ---"; \
	   docker push "$$IMG"; \
	done
	@echo "==> All images built and pushed with tag $(IMAGE_TAG)"

secrets:
	@mkdir -p $(SECRETS_DIR)
	@chmod 700 $(SECRETS_DIR)
	@sha256() { if command -v sha256sum >/dev/null 2>&1; then sha256sum; else shasum -a 256; fi; }; \
	for name in $(SECRET_NAMES); do \
	   file="$(SECRETS_DIR)/$$name"; \
	   if [ ! -s "$$file" ]; then \
	      ( umask 077; printf 'k%s' "$$(od -An -N32 -tx1 /dev/urandom | tr -d ' \n')" > "$$file" ); \
	      echo "==> Generated random secret $$file"; \
	   fi; \
	   chmod 600 "$$file"; \
	   sum="$$(tr -d '[:space:]' < "$$file" | sha256 | cut -d' ' -f1)"; \
	   for leaked in $(LEAKED_SECRET_SHA256); do \
	      if [ "$$sum" = "$$leaked" ]; then \
	         echo "ERROR: $$file holds a credential that was previously hardcoded in this repository and is public."; \
	         echo "       Rotate it with 'make rotate-secrets' before deploying."; \
	         exit 1; \
	      fi; \
	   done; \
	done

# Replaces every secret with a new random value. Swarm cannot remove secrets that are in use, so the
# stack must be removed first.
rotate-secrets:
	@if docker stack ls --format '{{.Name}}' 2>/dev/null | grep -qx '$(STACK_NAME)'; then \
	   echo "ERROR: stack '$(STACK_NAME)' is deployed; run 'make undeploy' first."; \
	   exit 1; \
	fi
	@for name in $(SECRET_NAMES); do \
	   docker secret rm "deposit_$$name" >/dev/null 2>&1 || true; \
	   rm -f "$(SECRETS_DIR)/$$name"; \
	done
	@$(MAKE) --no-print-directory secrets
	@echo "==> All secrets rotated. NOTE: an existing Postgres data volume keeps its old superuser password:"
	@echo "    run ALTER USER postgres PASSWORD '<value of $(SECRETS_DIR)/postgres_password>' on it, or remove the volume (deletes all data)."

deploy: registry secrets
	@echo "==> Ensuring Docker Swarm is initialized..."
	@if [ "$$(docker info --format '{{.Swarm.LocalNodeState}}')" != "active" ]; then \
	   docker swarm init >/dev/null 2>&1 || docker swarm init --advertise-addr 127.0.0.1; \
	fi
	@NODE_ID=$$(docker info --format '{{.Swarm.NodeID}}'); \
	docker node update --label-add stateful=true "$$NODE_ID" >/dev/null
	@for name in $(SECRET_NAMES); do \
	   if ! docker secret inspect "deposit_$$name" >/dev/null 2>&1; then \
	      echo "==> Creating Docker secret: deposit_$$name"; \
	      docker secret create "deposit_$$name" "$(SECRETS_DIR)/$$name" >/dev/null || exit 1; \
	   fi; \
	done
	@echo "==> Deploying stack '$(STACK_NAME)' with IMAGE_TAG=$(IMAGE_TAG)..."
	REGISTRY=$(REGISTRY) IMAGE_TAG=$(IMAGE_TAG) docker stack deploy -c $(STACK_FILE) $(STACK_NAME)
	@echo "==> Stack '$(STACK_NAME)' deployed. Use 'docker stack services $(STACK_NAME)' to check status."
	@echo "==> Dashboard admin token for POST /api/login is in $(SECRETS_DIR)/dashboard_admin_token"

undeploy:
	docker stack rm $(STACK_NAME)

# Integration tests TRUNCATE tables and delete JetStream streams, so they only run against the
# dedicated, disposable `deposits_test` database of the compose stack (see pkg/testenv).
TEST_DATABASE_URL ?= postgres://postgres:postgres@127.0.0.1:5432/deposits_test?sslmode=disable
TEST_NATS_URL ?= nats://127.0.0.1:4222

test:
	@echo "==> Starting infrastructure services for testing..."
	docker compose -f $(COMPOSE_FILE) up -d postgres nats
	@echo "==> Waiting for PostgreSQL to be ready..."
	@ready=0; \
	for i in $$(seq 1 60); do \
	   if docker compose -f $(COMPOSE_FILE) exec -T postgres pg_isready -U postgres -d deposits_db >/dev/null 2>&1; then \
	      ready=1; echo "PostgreSQL is ready!"; break; \
	   fi; \
	   sleep 1; \
	done; \
	if [ "$$ready" != 1 ]; then echo "ERROR: PostgreSQL did not become ready"; exit 1; fi
	@docker compose -f $(COMPOSE_FILE) exec -T postgres psql -U postgres -tAc \
	   "SELECT 1 FROM pg_database WHERE datname = 'deposits_test'" | grep -q 1 || \
	   docker compose -f $(COMPOSE_FILE) exec -T postgres createdb -U postgres deposits_test
	@echo "==> Running tests across all modules (integration tests enabled against deposits_test)..."
	@set -e; \
	for mod in $(MODULES); do \
	   echo "--- Testing $$mod ---"; \
	   (cd $$mod && EVENTLEDGER_INTEGRATION=1 EVENTLEDGER_TEST_DATABASE_URL='$(TEST_DATABASE_URL)' \
	      EVENTLEDGER_TEST_NATS_URL='$(TEST_NATS_URL)' go test -v -race -count=1 ./...) || { docker compose -f $(COMPOSE_FILE) down; exit 1; }; \
	done
	@echo "==> Stopping infrastructure services..."
	docker compose -f $(COMPOSE_FILE) down

lint:
	@echo "==> Vet & Linting all modules..."
	@for mod in $(MODULES); do \
	  echo "--- Vetting $$mod ---"; \
	  (cd $$mod && go vet ./...) || exit 1; \
	done
	@if command -v golangci-lint >/dev/null 2>&1; then \
	  for mod in $(MODULES); do \
	    echo "--- Linting $$mod ---"; \
	    (cd $$mod && golangci-lint run --modules-download-mode=vendor ./...) || exit 1; \
	  done; \
	  echo "==> All linters passed successfully!"; \
	fi

tidy:
	@for mod in $(MODULES); do \
	  (cd $$mod && go mod tidy) || exit 1; \
	done
	go work sync
	go work vendor
	@for mod in $(MODULES); do \
	  rm -rf $$mod/vendor; \
	  ln -s "$(CURDIR)/vendor" $$mod/vendor; \
	done

up:
	docker compose -f $(COMPOSE_FILE) up --build -d

down:
	docker compose -f $(COMPOSE_FILE) down

scale:
	docker compose -f $(COMPOSE_FILE) up --build -d --scale depositor=2

loadgen:
	go run ./services/gateway/cmd/loadgen -url http://localhost:8081 -api-key-file $(SECRETS_DIR)/api_key -requests 2000 -concurrency 200

publisher-stats:
	@echo "==> Querying /stats on all running publisher containers (port 8090):"
	@for cid in $$(docker ps -qf "name=$(STACK_NAME)_publisher"); do \
	   echo -n "$$cid: "; \
	   docker exec "$$cid" wget -qO- http://127.0.0.1:8090/stats; \
	   echo ""; \
	done

build-loadgen:
	go build -ldflags="$(LDFLAGS)" -o bin/loadgen ./services/gateway/cmd/loadgen

chaos-500k: build-loadgen
	@RUN_ID="500k-$$(date -u +%Y%m%d%H%M%S)"; \
	echo "==> Starting 500,000 request validation run (RUN_ID=$$RUN_ID) with live chaos..."; \
	./scripts/chaos.sh & \
	CHAOS_PID=$$!; \
	./bin/loadgen -url http://localhost:8081 -api-key-file $(SECRETS_DIR)/api_key -run-id "$$RUN_ID" -requests 500000 -concurrency 256; \
	kill "$$CHAOS_PID" >/dev/null 2>&1 || true; \
	./scripts/verify_phase3.sh "$$RUN_ID" 500000

chaos-5m: build-loadgen
	@RUN_ID="5m-$$(date -u +%Y%m%d%H%M%S)"; \
	echo "==> Starting 5,000,000 request production run (RUN_ID=$$RUN_ID) with live chaos..."; \
	./scripts/chaos.sh & \
	CHAOS_PID=$$!; \
	./bin/loadgen -url http://localhost:8081 -api-key-file $(SECRETS_DIR)/api_key -run-id "$$RUN_ID" -requests 5000000 -concurrency 256; \
	kill "$$CHAOS_PID" >/dev/null 2>&1 || true; \
	./scripts/verify_phase3.sh "$$RUN_ID" 5000000

metrics-check:
	@echo "==> Validating /metrics endpoints from inside the stack's Prometheus task via promtool check metrics..."
	@# The overlay network is intentionally not attachable, so the check runs inside the Prometheus task.
	@PROM_CID="$$(docker ps -qf "name=$(STACK_NAME)_prometheus" | head -n 1)"; \
	if [ -z "$$PROM_CID" ]; then \
	   echo "ERROR: no running Prometheus task found for stack '$(STACK_NAME)'"; \
	   exit 1; \
	fi; \
	for target in "gateway:9090" "publisher:9090" "depositor:9090" "dashboard:9090"; do \
	   echo "  -> Checking http://$$target/metrics ..."; \
	   docker exec "$$PROM_CID" /bin/sh -c "wget -qO- http://$$target/metrics | promtool check metrics" || exit 1; \
	   echo "     OK: $$target passed promtool check metrics with 0 warnings!"; \
	done
	@echo "==> Verifying Prometheus recording rules syntax via promtool check rules..."
	@docker run --rm -v "$(CURDIR)/deploy/prometheus/rules:/rules:ro" --entrypoint /bin/promtool prom/prometheus:v2.55.1 \
	   check rules /rules/recording_rules.yml
	@echo "==> ALL METRICS & RULES CHECKS PASSED!"