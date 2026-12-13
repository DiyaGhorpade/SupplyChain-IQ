"""SupplyChainIQ ETL: S3 bronze -> Postgres raw -> dbt (staging, marts, tests) -> anomaly report.

truncate_landing >> spark_batch_load >> upsert_raw (6 parallel) >> dbt_run >> dbt_test >> anomaly_report

`dbt_test` is the data-quality gate: if a test fails the DAG run fails and the report is not produced.
Trigger manually with a different look-back, e.g.
  airflow dags trigger supplychain_etl --conf '{"lookback_days": 30}'
(or edit the `lookback_days` param in the UI).
"""
from __future__ import annotations

import logging
import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.utils.task_group import TaskGroup

log = logging.getLogger(__name__)

CONN_ID = "supplychain_pg"
TABLES = ["orders", "shipments", "carrier_events", "inventory", "supplier_metrics", "weather"]
DBT = os.getenv("DBT_BIN", "/opt/dbt-venv/bin/dbt")
DBT_ARGS = "--project-dir /opt/airflow/dbt --profiles-dir /opt/airflow/dbt"
# keep dbt's build output out of the mounted project dir
DBT_ENV = {"DBT_TARGET_PATH": "/tmp/dbt_target", "DBT_LOG_PATH": "/tmp/dbt_logs"}

SPARK_SUBMIT = (
    'spark-submit --master "local[*]" --packages "$SPARK_PACKAGES" '
    "--conf spark.jars.ivy=/tmp/.ivy2 "
    "/opt/airflow/spark/batch_load.py "
    "--since {{ macros.ds_add(ds, -(params.lookback_days | int)) }}"
)


def report_anomalies(**_):
    hook = PostgresHook(postgres_conn_id=CONN_ID)
    by_type = hook.get_records(
        "SELECT anomaly_type, count(*) FROM analytics.fct_shipment_anomalies GROUP BY 1 ORDER BY 2 DESC"
    )
    flagged = hook.get_records(
        "SELECT supplier_id, late_rate, late_rate_zscore FROM analytics.dim_suppliers "
        "WHERE is_anomalous_supplier ORDER BY late_rate_zscore DESC"
    )
    n_suppliers = hook.get_first("SELECT count(*) FROM analytics.dim_suppliers")[0]
    for kind, n in by_type:
        log.info("anomalies  %-22s %s", kind, n)
    for supplier, late_rate, z in flagged:
        log.info("flagged supplier %s  late_rate=%s  z=%s", supplier, late_rate, z)
    log.info("supplier profiles analysed: %s", n_suppliers)
    return {
        "anomalies_by_type": {k: int(n) for k, n in by_type},
        "flagged_suppliers": [r[0] for r in flagged],
        "suppliers_profiled": int(n_suppliers),
    }


with DAG(
    dag_id="supplychain_etl",
    description="S3 bronze -> Postgres raw -> dbt -> anomaly report",
    start_date=datetime(2024, 1, 1),
    schedule="@hourly",
    catchup=False,
    max_active_runs=1,
    params={"lookback_days": 14},
    default_args={"owner": "data-eng", "retries": 2, "retry_delay": timedelta(minutes=2)},
    tags=["supplychain", "spark", "dbt"],
) as dag:
    truncate_landing = SQLExecuteQueryOperator(
        task_id="truncate_landing",
        conn_id=CONN_ID,
        sql=[f"TRUNCATE raw.{t}_landing;" for t in TABLES],
    )

    spark_batch_load = BashOperator(task_id="spark_batch_load", bash_command=SPARK_SUBMIT)

    with TaskGroup("upsert_raw") as upsert_raw:
        for t in TABLES:
            SQLExecuteQueryOperator(
                task_id=f"upsert_{t}",
                conn_id=CONN_ID,
                sql=f"INSERT INTO raw.{t} SELECT * FROM raw.{t}_landing ON CONFLICT (event_id) DO NOTHING;",
            )

    dbt_run = BashOperator(
        task_id="dbt_run", bash_command=f"{DBT} run {DBT_ARGS}", env=DBT_ENV, append_env=True
    )
    dbt_test = BashOperator(
        task_id="dbt_test", bash_command=f"{DBT} test {DBT_ARGS}", env=DBT_ENV, append_env=True
    )
    anomaly_report = PythonOperator(task_id="anomaly_report", python_callable=report_anomalies)

    truncate_landing >> spark_batch_load >> upsert_raw >> dbt_run >> dbt_test >> anomaly_report
