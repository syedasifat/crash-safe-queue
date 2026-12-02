.PHONY: up down test lint chaos

up:
	docker compose up -d --wait redis

down:
	docker compose down

test: up
	uv run pytest -v

lint:
	uv run ruff check . && uv run ruff format --check .

chaos: up
	uv run python -m bench.chaos
