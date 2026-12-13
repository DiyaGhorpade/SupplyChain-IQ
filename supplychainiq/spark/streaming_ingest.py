"""Structured Streaming: Kafka (6 topics) -> validated, de-duplicated parquet on S3 (bronze).

Layout:  s3a://<bucket>/bronze/<topic>/dt=YYYY-MM-DD/part-*.parquet
Rejects: s3a://<bucket>/quarantine/<topic>/   (malformed JSON / missing event_id or event_ts)

  spark-submit ... streaming_ingest.py --bootstrap kafka:9092            # continuous
  spark-submit ... streaming_ingest.py --bootstrap kafka:9092 --once     # drain backlog, then exit
"""
import argparse

from pyspark.sql import functions as F

from common import bronze_path, build_spark, cast_timestamps, lake_root, quarantine_path
from schemas import TOPICS, struct_for


def make_batch_writer():
    def write(batch_df, batch_id):
        raw = batch_df.select("topic", F.col("value").cast("string").alias("json")).persist()
        try:
            counts = {r["topic"]: r["count"] for r in raw.groupBy("topic").count().collect()}
            for topic in TOPICS:
                if not counts.get(topic):
                    continue
                parsed = (
                    raw.filter(F.col("topic") == topic)
                    .select("json", F.from_json("json", struct_for(topic)).alias("r"))
                    .select("json", "r.*")
                )
                parsed = cast_timestamps(parsed, topic)
                is_valid = F.col("event_id").isNotNull() & F.col("event_ts").isNotNull()

                good = (
                    parsed.filter(is_valid)
                    .drop("json")
                    .dropDuplicates(["event_id"])
                    .withColumn("dt", F.to_date("event_ts"))
                    .withColumn("_ingested_at", F.current_timestamp())
                )
                good.write.mode("append").partitionBy("dt").parquet(bronze_path(topic))

                bad = parsed.filter(~is_valid).select("json").withColumn("_ingested_at", F.current_timestamp())
                n_bad = bad.count()
                if n_bad:
                    bad.write.mode("append").json(quarantine_path(topic))
                print(f"batch={batch_id} topic={topic} rows={counts[topic]} quarantined={n_bad}", flush=True)
        finally:
            raw.unpersist()

    return write


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bootstrap", default="localhost:29092")
    ap.add_argument("--interval", type=int, default=10, help="micro-batch interval, seconds")
    ap.add_argument("--max-offsets", type=int, default=50_000, help="max records per micro-batch")
    ap.add_argument("--once", action="store_true", help="process everything available, then stop")
    a = ap.parse_args()

    spark = build_spark("supplychainiq-bronze-ingest")
    spark.sparkContext.setLogLevel("WARN")

    stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", a.bootstrap)
        .option("subscribe", ",".join(TOPICS))
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", a.max_offsets)
        .option("failOnDataLoss", "false")
        .load()
        .select("topic", "value")
    )

    writer = stream.writeStream.foreachBatch(make_batch_writer()).option(
        "checkpointLocation", f"{lake_root()}/_checkpoints/bronze_ingest"
    )
    writer = writer.trigger(availableNow=True) if a.once else writer.trigger(processingTime=f"{a.interval} seconds")
    writer.start().awaitTermination()


if __name__ == "__main__":
    main()
