.PHONY: help config check test test-integration test-all migrate upgrade run \
        build secret migrate-job deploy up check-image

SERVICE := notifications
CLUSTER ?= aiip
CONTEXT ?= k3d-$(CLUSTER)
IMAGE ?=
KUBECTL := kubectl --context $(CONTEXT) -n apps
ON_HOST := DATABASE__POSTGRES_HOST=localhost CACHE__HOST=localhost \
           AUTH__URL=http://localhost:8001 PROJECTS__URL=http://localhost:8003 \
           TRACING__ENABLED=true TRACING__OTLP_ENDPOINT=http://localhost:4318 \
           RABBITMQ__URL=$$(sed -n 's|^url = "\(amqp://[^@]*@\)[^:/]*\(.*\)"|\1localhost\2|p' config.toml)
NEED_FORWARD = @nc -z localhost 5432 2>/dev/null || { echo "инфра закрыта: запусти make -C ../infra forward в соседнем терминале"; exit 1; }

help:
	@printf 'config  config.toml из примера и выдачи инфры (первый запуск)\n'
	@printf 'check  Static format, lint and type checks\n'
	@printf 'test  Unit tests\n'
	@printf 'test-integration  Docker integration tests\n'
	@printf 'test-all  Unit and integration tests\n'
	@printf 'migrate MSG=...  Generate an Alembic migration\n'
	@printf 'upgrade  Apply migrations\n'
	@printf 'run  Start the service locally\n'
	@printf 'up  Build, import, update Secret, migrate and roll out (k3d-aiip, apps)\n'
	@printf 'build, migrate-job, deploy  Pass the same IMAGE=repository:tag to each target\n'
	@printf 'secret  Create or update the cluster Secret from config.toml\n'
check:
	uv run --no-sync ruff format --check src tests
	uv run --no-sync ruff check src tests
	uv run --no-sync mypy src tests
test:
	uv run --no-sync pytest tests/unit -q
test-integration:
	uv run --no-sync pytest tests/integration -q
test-all: test test-integration
config:
	@test -f config.toml && { echo "config.toml уже есть"; exit 1; } || true
	@{ sed -n '/^\[service\]/,/^\[database\]/p' config.toml.example | sed '$$d'; \
	   $(MAKE) -s -C ../infra service name=$(SERVICE); } > config.toml
	@echo "config.toml создан; впиши auth.client_secret из make client name=$(SERVICE) в auth"
migrate:
	$(NEED_FORWARD)
	@test -f config.toml || { echo "нужен config.toml: make config"; exit 1; }
	$(ON_HOST) uv run --no-sync alembic revision --autogenerate -m "$(MSG)"
upgrade:
	$(NEED_FORWARD)
	@test -f config.toml || { echo "нужен config.toml: make config"; exit 1; }
	$(ON_HOST) uv run --no-sync alembic upgrade head
run:
	$(NEED_FORWARD)
	@test -f config.toml || { echo "нужен config.toml: make config"; exit 1; }
	$(ON_HOST) uv run --no-sync python -m src

check-image:
	@image="$(IMAGE)"; case "$${image##*/}" in \
		*:latest|*:|"") echo "Set IMAGE=repository:tag with a unique tag"; exit 1 ;; \
		*:*) ;; \
		*) echo "Set IMAGE=repository:tag with a unique tag"; exit 1 ;; \
	esac

build: check-image
	BUILDX_NO_DEFAULT_ATTESTATIONS=1 docker build --build-context kit=../aiip-kit -t "$(IMAGE)" .
	k3d image import "$(IMAGE)" -c "$(CLUSTER)"

secret migrate-job deploy: SHELL := /bin/bash

secret:
	@test -f config.toml || { echo "нужен config.toml: make config"; exit 1; }
	@set -o pipefail; $(KUBECTL) create secret generic $(SERVICE) --from-file=config.toml \
		--dry-run=client -o yaml | $(KUBECTL) apply -f -

migrate-job: check-image
	@grep -q "image: aiip-$(SERVICE):dev" k8s/migrate.yaml || { echo "в k8s/migrate.yaml нет image: aiip-$(SERVICE):dev — замена образа не сработает"; exit 1; }
	$(KUBECTL) delete job $(SERVICE)-migrate --ignore-not-found
	@set -o pipefail; sed 's|image: aiip-$(SERVICE):dev$$|image: $(IMAGE)|' k8s/migrate.yaml | $(KUBECTL) apply -f -
	@$(KUBECTL) wait --for=condition=complete job/$(SERVICE)-migrate --timeout=180s || { $(KUBECTL) logs job/$(SERVICE)-migrate; exit 1; }

deploy: check-image
	@grep -qx '[[:space:]]*image: aiip-$(SERVICE):dev' k8s/deployment.yaml || \
		{ echo "в k8s/deployment.yaml нет image: aiip-$(SERVICE):dev — замена образа не сработает"; exit 1; }
	@set -o pipefail; kubectl kustomize k8s | sed 's|image: aiip-$(SERVICE):dev$$|image: $(IMAGE)|' | $(KUBECTL) apply -f -
	@$(KUBECTL) rollout status deployment/$(SERVICE) --timeout=180s || { $(KUBECTL) rollout undo deployment/$(SERVICE); exit 1; }

up:
	@image="$(IMAGE)"; \
	if test -z "$$image"; then \
		tag=$$(date -u +%Y%m%d%H%M%S) || exit 1; \
		image="aiip-$(SERVICE):local-$$tag-$$$$"; \
	fi; \
	$(MAKE) --no-print-directory build IMAGE="$$image" && \
	$(MAKE) --no-print-directory secret && \
	$(MAKE) --no-print-directory migrate-job IMAGE="$$image" && \
	$(MAKE) --no-print-directory deploy IMAGE="$$image"
