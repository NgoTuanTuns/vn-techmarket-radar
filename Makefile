.PHONY: up down lint test ingest dbt quality
up:
	docker compose -f docker-compose.yml up -d
down:
	docker compose -f docker-compose.yml down
lint:
	uv run ruff check .
test:
	uv run pytest tests/
ingest:
	uv run python -m source.ingestion.vietnamwork_ingestion
dbt:
	cd dbt_project && uv run --env-file ../.env dbt build --profiles-dir .
quality:
	uv run python quality/run_quality_gate.py
