"""Static checks that keep the layers consistent: Spark schemas <-> Postgres DDL <-> compose <-> dbt <-> DAG."""
import re
import sys
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "spark"))

from schemas import KEY_COLUMNS, TOPICS, columns  # noqa: E402

SQL_TYPES = {
    "string": "TEXT", "int": "INTEGER", "double": "DOUBLE PRECISION",
    "boolean": "BOOLEAN", "timestamp": "TIMESTAMP", "date": "DATE",
}
DDL = (ROOT / "docker/postgres/01_raw_schema.sql").read_text()


def parse_table(name):
    m = re.search(rf"CREATE TABLE IF NOT EXISTS raw\.{name} \((.*?)\n\);", DDL, re.S)
    assert m, f"raw.{name} missing from DDL"
    cols = []
    for line in m.group(1).strip().splitlines():
        line = line.strip().rstrip(",")
        cname, rest = line.split(None, 1)
        cols.append((cname, re.split(r"\s+(PRIMARY|NOT)\b", rest)[0].strip()))
    return cols


def test_ddl_matches_spark_schemas():
    for topic in TOPICS:
        expected = [(n, SQL_TYPES[t]) for n, t in columns(topic)]
        assert parse_table(topic) == expected, topic
        assert f"CREATE TABLE IF NOT EXISTS raw.{topic}_landing (LIKE raw.{topic});" in DDL


def test_key_columns_exist():
    for topic in TOPICS:
        names = {n for n, _ in columns(topic)}
        assert set(KEY_COLUMNS[topic]) <= names


def test_compose_services():
    doc = yaml.safe_load((ROOT / "docker-compose.yml").read_text())
    expected = {"postgres", "kafka", "kafka-init", "minio", "minio-init", "spark-streaming",
                "airflow-init", "airflow-webserver", "airflow-scheduler", "producer"}
    assert expected <= set(doc["services"])
    # every host path mounted into a container must exist
    for svc in doc["services"].values():
        for v in svc.get("volumes", []) + svc.get("<<", {}).get("volumes", []):
            if isinstance(v, str) and v.startswith("./"):
                assert (ROOT / v.split(":")[0]).exists(), v


def test_dbt_project_and_models():
    proj = yaml.safe_load((ROOT / "dbt/dbt_project.yml").read_text())
    assert {"late_threshold_hours", "cold_chain_max_c", "weight_variance_pct_max"} <= set(proj["vars"])
    for f in (ROOT / "dbt/models").rglob("*.yml"):
        yaml.safe_load(f.read_text())
    sources = yaml.safe_load((ROOT / "dbt/models/staging/sources.yml").read_text())
    assert {t["name"] for t in sources["sources"][0]["tables"]} == set(TOPICS)
    for t in TOPICS:
        assert (ROOT / f"dbt/models/staging/stg_{t}.sql").exists()


def test_dag_compiles_and_wires_all_tables():
    src = (ROOT / "airflow/dags/supplychain_etl.py").read_text()
    compile(src, "supplychain_etl.py", "exec")
    tables = re.search(r"TABLES = \[(.*?)\]", src, re.S).group(1)
    assert set(re.findall(r'"(\w+)"', tables)) == set(TOPICS)
    for task in ("truncate_landing", "spark_batch_load", "dbt_run", "dbt_test", "anomaly_report"):
        assert f'"{task}"' in src or f"{task} =" in src
