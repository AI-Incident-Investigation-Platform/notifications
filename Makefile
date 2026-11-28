.PHONY: help check test test-integration test-all migrate upgrade run
help:
	@printf 'check  Static format, lint and type checks\n'
	@printf 'test  Unit tests\n'
	@printf 'test-integration  Docker integration tests\n'
	@printf 'test-all  Unit and integration tests\n'
	@printf 'migrate MSG=...  Generate an Alembic migration\n'
	@printf 'upgrade  Apply migrations\n'
	@printf 'run  Start the service locally\n'
check:
	uv run --no-sync ruff format --check src tests
	uv run --no-sync ruff check src tests
	uv run --no-sync mypy src tests
test:
	uv run --no-sync pytest tests/unit -q
test-integration:
	uv run --no-sync pytest tests/integration -q
test-all: test test-integration
migrate:
	uv run --no-sync alembic revision --autogenerate -m "$(MSG)"
upgrade:
	uv run --no-sync alembic upgrade head
run:
	uv run --no-sync python -m src
