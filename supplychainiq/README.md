# SupplyChainIQ

Real-time supply-chain data pipeline: **Kafka → PySpark → S3 → Airflow → dbt → PostgreSQL**.

Six simulated sources (ERP orders, TMS shipments, carrier telemetry, WMS inventory, supplier quality feed,
weather) stream into Kafka. PySpark validates and lands them as date-partitioned parquet on S3 (MinIO locally).
Airflow loads the bronze layer into Postgres and runs dbt transformations with automated data-quality tests
that flag shipment anomalies and risky suppliers.

```
 generate_events.py ──► Kafka (6 topics) ──► Spark Structured Streaming ──► S3  bronze/<topic>/dt=YYYY-MM-DD/
   (6 sources)                                 validate · dedupe · quarantine         │
                                                                                      ▼
   Airflow DAG (hourly):  truncate landing ► Spark batch load (JDBC) ► upsert raw ► dbt run ► dbt test ► anomaly report
                                                                          │            │
                                                          Postgres  raw ──┴► staging ─┴► analytics (marts)
```

## Quick start

Requires Docker (≈6 GB RAM free) and `make`.

```bash
make up          # Kafka, MinIO, Postgres, Spark streaming job, Airflow (UI: http://localhost:8080, admin/admin)
make produce     # 100,000 synthetic events -> Kafka   (N=250000 make produce for more)
make logs        # watch the streaming job write micro-batches to S3 (MinIO console: http://localhost:9001)
make trigger     # run the Airflow DAG now (it also runs hourly)
make psql        # query the results, see scripts/example_queries.sql
```

First start is slow: images build and Spark downloads its connector JARs. If the DAG fails on the first
trigger because no data has reached S3 yet, wait for `make logs` to show batches and trigger again.

## Data layers

| Layer | Where | Contents |
|---|---|---|
| bronze | `s3://supplychainiq/bronze/<topic>/dt=…` | validated, de-duplicated parquet, partitioned by event date |
| quarantine | `s3://supplychainiq/quarantine/<topic>/` | malformed JSON / missing `event_id` or `event_ts` |
| raw | Postgres `raw.*` | idempotent history, `PRIMARY KEY (event_id)` |
| staging | Postgres `staging.*` | dbt views, one per source |
| analytics | Postgres `analytics.*` | `fct_shipments`, `fct_shipment_anomalies`, `dim_suppliers`, `fct_inventory_status`, `mart_daily_kpis` |

## Anomaly detection and data quality

Thresholds are dbt vars in `dbt/dbt_project.yml`:

| Anomaly | Rule (default) |
|---|---|
| `LATE_DELIVERY` | delivered > 2 h after planned ETA |
| `UNDELIVERED_OVERDUE` | not delivered and > 2 h past planned ETA |
| `COLD_CHAIN_BREACH` | cold-chain shipment with a reading > 8 °C |
| `WEIGHT_MISMATCH` | weight differs from expected by > 5 % |
| anomalous supplier | late-rate z-score across the 12 supplier profiles > 1.5 (`dim_suppliers.is_anomalous_supplier`) |

`dbt test` runs on every DAG run and gates the report: uniqueness/not-null/accepted-values/relationship tests
on all models plus singular tests (delivery after creation, metric ranges, no negative inventory,
≥ 10 supplier profiles). Spark also rejects rows with missing business keys, and Postgres de-duplicates on `event_id`.

## Layout

```
producers/generate_events.py   seeded generator (also --dry-run)
spark/                         streaming_ingest.py, batch_load.py, schemas.py (single source of truth), common.py
airflow/dags/supplychain_etl.py
dbt/                           staging · intermediate · marts · tests · macros
docker/                        Dockerfiles + Postgres init SQL
docker-compose.yml  Makefile  tests/
```

## Using real AWS S3

Copy `.env.example` to `.env`, set `S3_ENDPOINT=` (empty), a real `S3_BUCKET`, and IAM keys with read/write on the bucket.
The same Spark code runs unchanged; just skip MinIO (`docker compose up -d` still starts it harmlessly).

## Performance note

`batch_load.py --since DATE` reads only the partitions `dt >= DATE` (partition pruning), and the DAG's
`lookback_days` param (default 14) controls that window; omitting `--since` is a full scan. To quantify the
benefit on your data, run the DAG once with a short lookback and once with a very large one and compare task
durations in the Airflow UI.

## Tests

```bash
pip install -r requirements.txt && make test
```

Covers the generator (determinism, six sources, injected anomalies) and cross-layer consistency
(Spark schemas ↔ Postgres DDL ↔ compose ↔ dbt ↔ DAG).
