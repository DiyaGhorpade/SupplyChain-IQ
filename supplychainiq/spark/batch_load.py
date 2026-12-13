"""Batch load: bronze parquet (S3) -> Postgres landing tables (raw.<topic>_landing).

Airflow truncates the landing tables before this job and upserts them into raw.<topic>
afterwards (ON CONFLICT (event_id) DO NOTHING), so the pipeline is idempotent.

  --since YYYY-MM-DD   incremental: only read partitions dt >= since (partition pruning)
  (no --since)         full scan of the bronze layer
"""
import argparse
import json
import operator
import sys
from functools import reduce

from pyspark.errors import AnalysisException
from pyspark.sql import functions as F

from common import bronze_path, build_spark, jdbc_options
from schemas import KEY_COLUMNS, TOPICS, columns


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--since", help="load partitions with dt >= YYYY-MM-DD")
    ap.add_argument("--write-partitions", type=int, default=4, help="parallel JDBC writers")
    a = ap.parse_args()

    spark = build_spark("supplychainiq-batch-load")
    spark.sparkContext.setLogLevel("WARN")
    summary = {}

    for topic in TOPICS:
        try:
            df = spark.read.parquet(bronze_path(topic))
        except AnalysisException:
            summary[topic] = {"status": "no bronze data"}
            continue

        if a.since:
            df = df.filter(F.col("dt") >= F.to_date(F.lit(a.since)))

        df = df.dropDuplicates(["event_id"]).select(*[c for c, _ in columns(topic)]).cache()
        has_keys = reduce(operator.and_, [F.col(k).isNotNull() for k in KEY_COLUMNS[topic]])
        total = df.count()
        good = df.filter(has_keys)
        loaded = good.count()

        (
            good.coalesce(a.write_partitions)
            .write.format("jdbc")
            .options(**jdbc_options(f"raw.{topic}_landing"))
            .mode("append")
            .save()
        )
        df.unpersist()
        summary[topic] = {"read": total, "loaded": loaded, "rejected": total - loaded}

    print("BATCH_LOAD_SUMMARY " + json.dumps(summary), flush=True)
    if all(v.get("loaded", 0) == 0 for v in summary.values()):
        sys.exit("nothing loaded - is the streaming job running / has data reached the bronze layer?")


if __name__ == "__main__":
    main()
