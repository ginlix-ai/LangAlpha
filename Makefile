.PHONY: help config _ensure-env up down clean dev dev-web install check check-backend check-web check-all test test-sandbox e2b-templates daytona-snapshots daytona-v2-image test-web test-bridge test-kit bridge-shared test-market-protocol test-chartkit test-edgar-engine test-all lint data-probe setup-db migrate

help: ## Show available targets
	@grep -E '^[a-zA-Z0-9_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "\033[36m%-15s\033[0m %s\n", $$1, $$2}'

config: ## Interactive setup wizard (LLM, data, sandbox, web search/fetch)
	@bash scripts/configure.sh
# ---------------------------------------------------------------------------
# Docker Compose (full-stack)
# ---------------------------------------------------------------------------
up: _ensure-env _sandbox-prepare ## Start full stack; finish setup in the app (PROVIDER=docker|daytona|e2b overrides it)
	$(if $(PROVIDER),SANDBOX_PROVIDER=$(PROVIDER)) docker compose up --build

down: _ensure-env ## Stop all Docker Compose services
	docker compose down

clean: down ## Stop everything and remove stale sandbox containers
	@echo "Removing stale sandbox containers..."
	@docker rm -f $$(docker ps -aq --filter "name=langalpha-sandbox") 2>/dev/null || true
	@echo "Clean."

# docker-compose.yml reads .env, so a fresh checkout needs one before anything runs.
_ensure-env:
	@bash scripts/ensure_env.sh

# Build sandbox image only when provider needs it (docker)
_sandbox-prepare:
ifeq ($(PROVIDER),docker)
	@echo "Building sandbox image for docker provider..."
	docker build -f Dockerfile.sandbox -t langalpha-sandbox:latest .
endif

# ---------------------------------------------------------------------------
# Manual development (without Docker for backend/frontend)
# ---------------------------------------------------------------------------
install: ## Install all dependencies (backend + frontend + the CLI computers get; observability extra if .env enables OTel)
	@if [ -f .env ] && grep -qE "^OTEL_EXPORTER_OTLP_ENDPOINT=." .env; then \
		echo "→ OTEL_EXPORTER_OTLP_ENDPOINT set in .env — installing observability extra"; \
		uv sync --group dev --extra test --extra observability; \
	else \
		echo "→ OTel endpoint unset — skipping observability extra (set OTEL_EXPORTER_OTLP_ENDPOINT in .env to enable)"; \
		uv sync --group dev --extra test; \
	fi
	cd web && pnpm install
	cd cli && pnpm install --frozen-lockfile && pnpm build

dev: _ensure-env ## Start backend with hot-reload (requires DB + Redis running)
	uv run python server.py --reload

dev-web: ## Start frontend dev server
	cd web && pnpm dev

# ---------------------------------------------------------------------------
# Testing
# ---------------------------------------------------------------------------
check check-backend check-web check-all: export CHECK_TESTS = $(value TESTS)
check: ## Run the unit tests your change can affect, backend and web (TESTS="path ..." runs just those files or folders)
	uv run python -m scripts.check

check-backend: ## The backend half of check
	uv run python -m scripts.check --only backend

check-web: ## The web half of check
	uv run python -m scripts.check --only web

check-all: ## Run every backend and web unit test the same way
	uv run python -m scripts.check --all

test: ## Run backend unit tests, on four processes as CI does
	uv run pytest tests/unit/ -n 4 --dist load -rfE --tb=short

test-sandbox: _sandbox-prepare ## Run sandbox integration tests, in memory by default (PROVIDER=docker|daytona|daytona_v2|e2b)
	SANDBOX_TEST_PROVIDER=$(or $(PROVIDER),memory) uv run pytest tests/integration/sandbox/ -m integration -v --tb=short

e2b-templates: ## Build the E2B sandbox templates for every resource tier
	uv run python scripts/e2b_templates.py

daytona-snapshots: ## Build the Daytona sandbox snapshots for every resource tier
	uv run python scripts/daytona_snapshots.py

daytona-v2-image: ## Build the image for sandboxes on Daytona's second platform
	uv run python scripts/daytona_v2_image.py

test-web: ## Run frontend unit tests
	cd web && pnpm vitest run

BRIDGE := ../src/server/preview_proxy/bridge
test-bridge: ## Typecheck and test the preview page bridge against the viewer's protocol, on web's toolchain
	cd web && node $(BRIDGE)/generate-shared.mjs --check && pnpm exec tsc -p $(BRIDGE) && pnpm exec tsc -p $(BRIDGE)/tsconfig.test.json && pnpm exec vitest run --root $(BRIDGE)

test-kit: ## Test the dashboard kit in a page, on web's toolchain
	cd web && pnpm exec vitest run --root ../tests/unit/plugins

bridge-shared: ## Regenerate the bridge part compiled from the app's quote search and pin rule
	cd web && node $(BRIDGE)/generate-shared.mjs

test-market-protocol: ## Run the market-protocol package suite in its own environment
	cd libs/market-protocol && uv run pytest -v --tb=short

test-chartkit: ## Run the chartkit package suite in its own environment
	cd libs/chartkit && uv run pytest -v --tb=short

test-edgar-engine: ## Run the edgar-engine package suite in its own environment
	cd libs/edgar-engine && uv run pytest -v --tb=short

test-all: test test-web test-bridge test-kit test-market-protocol test-chartkit test-edgar-engine ## Run all tests (backend + frontend + page bridge + libs)
	$(MAKE) test-sandbox PROVIDER=memory

# ---------------------------------------------------------------------------
# Linting
# ---------------------------------------------------------------------------
lint: ## Run all linters (Ruff + ESLint)
	uv run ruff check src/ libs/market-protocol/ libs/chartkit/ libs/edgar-engine/
	cd web && pnpm lint

# ---------------------------------------------------------------------------
# Market data
# ---------------------------------------------------------------------------
data-probe: ## Probe provider entitlements and write data_routing.yaml (ARGS="--market cn --dry-run")
	uv run python -m scripts.data_probe run $(ARGS)

# ---------------------------------------------------------------------------
# Database
# ---------------------------------------------------------------------------
setup-db: _ensure-env ## Start PostgreSQL + Redis in Docker and initialize tables
	./scripts/start_db.sh

migrate: _ensure-env ## Run database migrations: the base chain, then each pack's
	uv run python -m src.packs.migrate upgrade
