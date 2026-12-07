.PHONY: up down lint test ingest dbt
up:
	docker compose -f docker/docker-compose.yml up -d
down:
	docker compose -f docker/docker-compose.yml down
lint:
	uv run ruff check .
test:
	uv run pytest tests/
ingest:
	uv run python -m ingestion.extractors.vietnamworks
dbt:
	cd dbt_project && uv run dbt build
