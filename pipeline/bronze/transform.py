"""Kafka record -> bronze row projection (pure, unit-testable)."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def to_bronze(df: DataFrame) -> DataFrame:
    """Project a Kafka source DataFrame into the bronze schema.

    Keeps the raw message untouched (raw_json) and adds ingestion metadata.
    """
    return df.select(
        F.col("value").cast("string").alias("raw_json"),
        F.col("topic").alias("kafka_topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.current_timestamp().alias("ingested_at"),
        F.to_date(F.current_timestamp()).alias("ingest_date"),
    )
