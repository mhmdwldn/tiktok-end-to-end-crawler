"""Bronze layer: Kafka -> Delta Lake on S3-compatible storage (streaming)."""

import os

from pyspark.sql import SparkSession

from transform import to_bronze

S3_ENDPOINT = os.getenv("LAKE_S3_ENDPOINT", "http://minio:9000")
S3_ACCESS_KEY = os.getenv("LAKE_S3_ACCESS_KEY", "minioadmin")
S3_SECRET_KEY = os.getenv("LAKE_S3_SECRET_KEY", "minioadmin")
KAFKA_BOOTSTRAP = os.getenv("LAKE_KAFKA_BOOTSTRAP", "kafka:29092")
KAFKA_TOPIC = os.getenv("LAKE_KAFKA_TOPIC", "tiktok.posts.raw")
BRONZE_PATH = os.getenv("LAKE_BRONZE_PATH", "s3a://lake/bronze/tiktok_posts")
CHECKPOINT_PATH = os.getenv(
    "LAKE_CHECKPOINT_PATH", "s3a://lake/_checkpoints/bronze_tiktok_posts"
)
TRIGGER_SECONDS = int(os.getenv("LAKE_TRIGGER_SECONDS", "30"))


def build_spark() -> SparkSession:
    return (
        SparkSession.builder.appName("bronze-tiktok-posts")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.hadoop.fs.s3a.endpoint", S3_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key", S3_ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.secret.key", S3_SECRET_KEY)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config(
            "spark.hadoop.fs.s3a.connection.ssl.enabled",
            str(S3_ENDPOINT.startswith("https")).lower(),
        )
        .getOrCreate()
    )


def main() -> None:
    spark = build_spark()
    source = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .load()
    )
    query = (
        to_bronze(source)
        .writeStream.format("delta")
        .option("checkpointLocation", CHECKPOINT_PATH)
        .partitionBy("ingest_date")
        .outputMode("append")
        .trigger(processingTime=f"{TRIGGER_SECONDS} seconds")
        .start(BRONZE_PATH)
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()
