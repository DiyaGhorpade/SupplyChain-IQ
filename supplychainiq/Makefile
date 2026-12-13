N ?= 100000

.PHONY: up down nuke produce trigger psql logs test dry-run

up:            ## build + start Kafka, MinIO, Postgres, Spark streaming, Airflow
	docker compose up -d --build

down:
	docker compose down

nuke:          ## stop and delete all data volumes
	docker compose down -v

produce:       ## send N synthetic events to Kafka (default 100000)
	docker compose run --rm producer python producers/generate_events.py --max-events $(N)

trigger:       ## run the Airflow DAG now
	docker compose exec airflow-scheduler airflow dags trigger supplychain_etl

psql:
	docker compose exec postgres psql -U supplychain -d supplychain

logs:          ## follow the streaming ingest job
	docker compose logs -f spark-streaming

dry-run:       ## print 5 generated events, no Kafka needed
	python producers/generate_events.py --dry-run --max-events 5

test:
	python -m pytest -q
