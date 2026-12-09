COMPOSE ?= docker-compose

.PHONY: sync check test test-unit db-up db-down migrate
sync:
	uv sync --locked
check:
	uv run --locked ruff check .
	uv run --locked ruff format --check .
	uv run --locked mypy
test:
	uv run --locked pytest -q
test-unit:
	uv run --locked pytest -q tests/unit
db-up:
	$(COMPOSE) up -d --wait
db-down:
	$(COMPOSE) down
migrate:
	uv run --locked alembic upgrade head
