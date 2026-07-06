from transform import to_bronze


def test_to_bronze_keeps_raw_and_adds_metadata(spark):
    src = spark.createDataFrame(
        [(bytearray(b'{"video_id": "123"}'), "tiktok.posts.raw", 0, 42)],
        "value binary, topic string, partition int, offset long",
    )

    out = to_bronze(src)

    assert set(out.columns) == {
        "raw_json", "kafka_topic", "kafka_partition",
        "kafka_offset", "ingested_at", "ingest_date",
    }
    row = out.first()
    assert row.raw_json == '{"video_id": "123"}'
    assert row.kafka_topic == "tiktok.posts.raw"
    assert row.kafka_partition == 0
    assert row.kafka_offset == 42
    assert row.ingested_at is not None
    assert row.ingest_date is not None
