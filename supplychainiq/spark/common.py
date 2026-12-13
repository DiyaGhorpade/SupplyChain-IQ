"""Shared Spark helpers: session (S3A / MinIO aware), lake paths, JDBC options."""
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from schemas import columns


def build_spark(app_name):
    b = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", os.getenv("SPARK_SHUFFLE_PARTITIONS", "8"))
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    )
    endpoint = os.getenv("S3_ENDPOINT")  # set for MinIO / any S3-compatible store; leave empty for AWS
    if endpoint:
        b = (
            b.config("spark.hadoop.fs.s3a.endpoint", endpoint)
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config("spark.hadoop.fs.s3a.connection.ssl.enabled", str(endpoint.startswith("https")).lower())
        )
    key, secret = os.getenv("AWS_ACCESS_KEY_ID"), os.getenv("AWS_SECRET_ACCESS_KEY")
    if key and secret:
        b = (
            b.config("spark.hadoop.fs.s3a.access.key", key)
            .config("spark.hadoop.fs.s3a.secret.key", secret)
            .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                    "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
        )
    return b.getOrCreate()


def lake_root():
    return f"s3a://{os.getenv('S3_BUCKET', 'supplychainiq')}"


def bronze_path(topic):
    return f"{lake_root()}/bronze/{topic}"


def quarantine_path(topic):
    return f"{lake_root()}/quarantine/{topic}"


def cast_timestamps(df, topic):
    """Cast ISO-8601 string columns to timestamp (unparseable values become null)."""
    for name, typ in columns(topic, with_dt=False):
        if typ == "timestamp":
            df = df.withColumn(name, F.col(name).cast("timestamp"))
    return df


def jdbc_options(table):
    host, port = os.getenv("PG_HOST", "localhost"), os.getenv("PG_PORT", "5432")
    return {
        "url": f"jdbc:postgresql://{host}:{port}/{os.getenv('PG_DB', 'supplychain')}",
        "dbtable": table,
        "user": os.getenv("PG_USER", "supplychain"),
        "password": os.getenv("PG_PASSWORD", "supplychain"),
        "driver": "org.postgresql.Driver",
        "batchsize": "10000",
    }
