# Medallion Lakehouse Pipeline Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Extend the existing TikTok crawler with a bronze→silver→gold medallion pipeline: Spark Structured Streaming (Kafka → Delta on MinIO), dbt+DuckDB (silver on MinIO, gold in Postgres), orchestrated by Airflow — all in one Docker Compose stack.

**Architecture:** The existing crawler keeps publishing raw `TikTokPost` JSON to Kafka topic `tiktok.posts.raw` (unchanged). A new always-on Spark streaming job lands those messages as-is into a Delta table on MinIO (bronze). dbt models running on DuckDB read bronze, clean/dedup into Parquet on MinIO (silver), and aggregate into Postgres tables (gold). An hourly Airflow DAG runs `dbt run` → `dbt test`.

**Tech Stack:** Docker Compose, MinIO (S3-compatible), Spark 3.5 + Delta Lake 3.2 (bitnami/spark image), dbt-duckdb ≥1.9 (DuckDB ≥1.1 with delta+httpfs+postgres extensions), Postgres 16, Airflow 2.10.

## Global Constraints

- **Do not modify** any existing crawler code (`source/main.py`, `source/controllers/`, `source/library/`, `source/helpers/`, existing tests). Spec: "The existing crawler code is not modified."
- Compose file: `source/deployment/compose.yaml`; all new services join the existing `kafka-net` network.
- Kafka must stay reachable from the **host** at `localhost:9092` (existing crawler CLI) AND from **containers** at `kafka:29092`.
- Credentials (local dev defaults, overridable via env): MinIO `minioadmin`/`minioadmin`, bucket `lake`; Postgres user/pass/db `gold`/`gold`/`gold`.
- Lake paths: bronze `s3a://lake/bronze/tiktok_posts` (Delta, partitioned by `ingest_date`), checkpoint `s3a://lake/_checkpoints/bronze_tiktok_posts`, silver `s3://lake/silver/` (Parquet).
- Kafka message shape (from `search_post.py:51`): a **plain `TikTokPost` JSON with aliases**, e.g. `{"video_id": "...", "title": "...", "desc": "...", "create_time": 1751500000, "hashtags": [...], "is_ad": false, "author": {"author_id","unique_id","nickname"}, "music": {"music_id","title"}, "video": {"video_id","duration","play"}, "stats": {"digg_count","share_count","comment_count","play_count"}}`. `exclude_none=True` means optional keys may be absent — every JSON extraction must tolerate missing keys (use `try_cast` / null-safe extraction). There is NO `$.payload` envelope.
- All commands below run from repo root `D:\Kerjaan\project\portofolio\tiktok-end-to-end-crawler` unless stated. Compose shorthand used throughout: `docker compose -f source/deployment/compose.yaml`.
- Windows host: Python-side commands use the existing venv; Spark/dbt/Airflow only ever run inside containers (no Java or dbt install on host).

---

### Task 1: Compose infra — MinIO, Postgres, Kafka dual listeners

**Files:**
- Modify: `source/deployment/compose.yaml`

**Interfaces:**
- Consumes: existing `zookeeper`, `kafka`, `elasticsearch`, `kibana` services.
- Produces: services `minio` (S3 API :9000, console :9001), `minio-init` (creates bucket `lake`), `postgres` (:5432, db `gold`); Kafka listeners `kafka:29092` (internal) + `localhost:9092` (host). Later tasks rely on these exact hostnames/ports/credentials.

- [ ] **Step 1: Fix Kafka listeners for container access**

In `source/deployment/compose.yaml`, replace the `kafka` service `environment` block:

```yaml
  kafka:
    image: confluentinc/cp-kafka:7.5.0
    container_name: kafka
    depends_on:
      - zookeeper
    ports:
      - "9092:9092"
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
      KAFKA_LISTENERS: PLAINTEXT://0.0.0.0:29092,PLAINTEXT_HOST://0.0.0.0:9092
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:29092,PLAINTEXT_HOST://localhost:9092
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT
      KAFKA_INTER_BROKER_LISTENER_NAME: PLAINTEXT
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
    networks:
      - kafka-net
```

- [ ] **Step 2: Add MinIO, minio-init, and Postgres services**

Append to the `services:` block of the same file:

```yaml
  minio:
    image: minio/minio:latest
    container_name: minio
    command: server /data --console-address ":9001"
    ports:
      - "9000:9000"
      - "9001:9001"
    environment:
      MINIO_ROOT_USER: minioadmin
      MINIO_ROOT_PASSWORD: minioadmin
    volumes:
      - minio-data:/data
    networks:
      - kafka-net

  minio-init:
    image: minio/mc:latest
    container_name: minio-init
    depends_on:
      - minio
    entrypoint: >
      /bin/sh -c "
      until mc alias set local http://minio:9000 minioadmin minioadmin; do sleep 1; done;
      mc mb -p local/lake;
      exit 0"
    networks:
      - kafka-net

  postgres:
    image: postgres:16
    container_name: postgres
    environment:
      POSTGRES_USER: gold
      POSTGRES_PASSWORD: gold
      POSTGRES_DB: gold
    ports:
      - "5432:5432"
    volumes:
      - pg-data:/var/lib/postgresql/data
    networks:
      - kafka-net
```

And extend the top-level `volumes:` block:

```yaml
volumes:
  es-data:
  minio-data:
  pg-data:
  ivy-cache:
```

(`ivy-cache` is used by Task 2's bronze service.)

- [ ] **Step 3: Bring services up and verify**

```bash
docker compose -f source/deployment/compose.yaml up -d zookeeper kafka minio minio-init postgres
docker compose -f source/deployment/compose.yaml logs minio-init
```
Expected: minio-init log contains `Bucket created successfully` (or `already own it` on re-run).

```bash
docker exec postgres psql -U gold -d gold -c "select 1;"
```
Expected: prints `1`.

```bash
docker exec kafka kafka-broker-api-versions --bootstrap-server kafka:29092 | head -1
```
Expected: broker id line, no connection error (proves internal listener works).

- [ ] **Step 4: Commit**

```bash
git add source/deployment/compose.yaml
git commit -m "feat(infra): add MinIO + Postgres, dual Kafka listeners for container access"
```

---

### Task 2: Bronze streaming job (Kafka → Delta on MinIO)

**Files:**
- Create: `pipeline/bronze/transform.py`
- Create: `pipeline/bronze/bronze_job.py`
- Create: `pipeline/bronze/conftest.py`
- Create: `pipeline/bronze/test_transform.py`
- Create: `pipeline/bronze/Dockerfile`
- Modify: `source/deployment/compose.yaml` (add `bronze` service)

**Interfaces:**
- Consumes: Kafka topic `tiktok.posts.raw` at `kafka:29092`; MinIO at `http://minio:9000`, bucket `lake`.
- Produces: `to_bronze(df: DataFrame) -> DataFrame` in `transform.py` — projects Kafka columns (`value`, `topic`, `partition`, `offset`) to bronze columns `raw_json (string)`, `kafka_topic (string)`, `kafka_partition (int)`, `kafka_offset (long)`, `ingested_at (timestamp)`, `ingest_date (date)`. Delta table at `s3a://lake/bronze/tiktok_posts` partitioned by `ingest_date`. Task 4's staging model reads exactly these 6 columns.

- [ ] **Step 1: Write the Dockerfile**

`pipeline/bronze/Dockerfile`:

```dockerfile
FROM bitnami/spark:3.5

USER root
RUN pip install --no-cache-dir pytest
USER 1001

WORKDIR /app
COPY . /app
```

- [ ] **Step 2: Write the failing test**

`pipeline/bronze/conftest.py`:

```python
import pytest
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder.master("local[1]")
        .appName("bronze-tests")
        .getOrCreate()
    )
    yield session
    session.stop()
```

`pipeline/bronze/test_transform.py`:

```python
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
```

- [ ] **Step 3: Add the bronze compose service**

Append to `services:` in `source/deployment/compose.yaml`:

```yaml
  bronze:
    build: ../../pipeline/bronze
    container_name: bronze
    depends_on:
      - kafka
      - minio-init
    environment:
      LAKE_S3_ENDPOINT: http://minio:9000
      LAKE_S3_ACCESS_KEY: minioadmin
      LAKE_S3_SECRET_KEY: minioadmin
      LAKE_KAFKA_BOOTSTRAP: kafka:29092
      LAKE_KAFKA_TOPIC: tiktok.posts.raw
      LAKE_BRONZE_PATH: s3a://lake/bronze/tiktok_posts
      LAKE_CHECKPOINT_PATH: s3a://lake/_checkpoints/bronze_tiktok_posts
    volumes:
      - ../../pipeline/bronze:/app
      - ivy-cache:/opt/bitnami/spark/.ivy2
    command: >
      spark-submit
      --packages io.delta:delta-spark_2.12:3.2.0,org.apache.hadoop:hadoop-aws:3.3.4,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1
      --conf spark.jars.ivy=/opt/bitnami/spark/.ivy2
      /app/bronze_job.py
    networks:
      - kafka-net
```

(The bind mount means code edits don't require image rebuilds; the ivy volume caches the Maven jars so only the first start downloads them.)

- [ ] **Step 4: Build image and run test to verify it fails**

```bash
docker compose -f source/deployment/compose.yaml build bronze
docker compose -f source/deployment/compose.yaml run --rm --entrypoint python bronze -m pytest /app/test_transform.py -v
```
Expected: FAIL — `ModuleNotFoundError: No module named 'transform'`.

- [ ] **Step 5: Write the transform**

`pipeline/bronze/transform.py`:

```python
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
```

- [ ] **Step 6: Run test to verify it passes**

```bash
docker compose -f source/deployment/compose.yaml run --rm --entrypoint python bronze -m pytest /app/test_transform.py -v
```
Expected: `1 passed`.

- [ ] **Step 7: Write the streaming job**

`pipeline/bronze/bronze_job.py`:

```python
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
```

- [ ] **Step 8: Start the bronze service and verify it reaches "streaming" state**

```bash
docker compose -f source/deployment/compose.yaml up -d bronze
# first start downloads jars from Maven — give it a few minutes, then:
docker logs bronze --tail 50
```
Expected: no stack traces; a `StreamingQuery` start log (e.g. `Starting new streaming query` / micro-batch logs). If Maven download fails, re-run `up -d bronze` (ivy cache resumes).

- [ ] **Step 9: Commit**

```bash
git add pipeline/bronze source/deployment/compose.yaml
git commit -m "feat(bronze): Spark structured streaming job Kafka -> Delta on MinIO"
```

---

### Task 3: Bronze end-to-end smoke (crawler → Kafka → Delta)

**Files:** none created — verification-only task.

**Interfaces:**
- Consumes: running compose stack (Task 1 + 2), existing crawler CLI.
- Produces: real TikTok data in `s3a://lake/bronze/tiktok_posts` for Tasks 4–6 to query.

- [ ] **Step 1: Produce real data through the existing crawler**

```bash
docker compose -f source/deployment/compose.yaml up -d zookeeper kafka minio minio-init postgres bronze
cd source
python main.py crawler --mode full --keyword "persib" -d kafka -o tiktok.posts.raw --count 12 --max-pages 2
cd ..
```
Expected: crawler logs `Search complete — N posts scraped` with N > 0.

- [ ] **Step 2: Wait one trigger interval (~30s), then verify Delta files landed in MinIO**

```bash
docker run --rm --network deployment_kafka-net --entrypoint /bin/sh minio/mc:latest -c "mc alias set local http://minio:9000 minioadmin minioadmin >/dev/null && mc ls -r local/lake/bronze/tiktok_posts/"
```
Expected: at least one `_delta_log/....json` entry and one `ingest_date=YYYY-MM-DD/part-....snappy.parquet` entry.
(If the network name differs, check with `docker network ls` — compose prefixes it with the deployment folder name.)

- [ ] **Step 3: Verify restart safety (checkpoint)**

```bash
docker compose -f source/deployment/compose.yaml restart bronze
docker logs bronze --tail 20
```
Expected: job resumes from checkpoint without errors and without re-writing old offsets (no duplicate-partition explosion in `mc ls` output).

---

### Task 4: dbt project — staging + silver on DuckDB, Airflow image with dbt

**Files:**
- Create: `pipeline/airflow/Dockerfile`
- Create: `pipeline/dbt/dbt_project.yml`
- Create: `pipeline/dbt/profiles.yml`
- Create: `pipeline/dbt/seeds/seed_bronze_sample.csv`
- Create: `pipeline/dbt/models/staging/stg_tiktok_posts.sql`
- Create: `pipeline/dbt/models/silver/silver_tiktok_posts.sql`
- Create: `pipeline/dbt/models/silver/silver_rejects.sql`
- Create: `pipeline/dbt/models/silver/schema.yml`
- Modify: `source/deployment/compose.yaml` (add `airflow` service)

**Interfaces:**
- Consumes: bronze Delta table columns `raw_json, kafka_topic, kafka_partition, kafka_offset, ingested_at, ingest_date` (Task 2); MinIO; Postgres (attached in Task 5, already declared in profile here).
- Produces: dbt models `stg_tiktok_posts` (view), `silver_tiktok_posts` (Parquet at `s3://lake/silver/silver_tiktok_posts.parquet`; columns: `video_id, title, description, created_at, hashtags_json (varchar JSON array), is_ad, author_id, author_unique_id, author_nickname, music_id, music_title, video_duration_s, digg_count, share_count, comment_count, play_count, ingested_at, post_date`), `silver_rejects`. Var `use_seed: true` switches staging to the seed fixture. Task 5 gold models `ref('silver_tiktok_posts')`.

- [ ] **Step 1: Write the Airflow+dbt Dockerfile**

`pipeline/airflow/Dockerfile`:

```dockerfile
FROM apache/airflow:2.10.4

RUN pip install --no-cache-dir "dbt-duckdb>=1.9.0" "duckdb>=1.1.0"
```

- [ ] **Step 2: Add the airflow compose service**

Append to `services:` in `source/deployment/compose.yaml`:

```yaml
  airflow:
    build: ../../pipeline/airflow
    container_name: airflow
    depends_on:
      - postgres
      - minio-init
    ports:
      - "8080:8080"
    environment:
      AIRFLOW__CORE__LOAD_EXAMPLES: "false"
      _AIRFLOW_WWW_USER_USERNAME: admin
      _AIRFLOW_WWW_USER_PASSWORD: admin
      LAKE_S3_HOST: minio:9000
      LAKE_S3_ACCESS_KEY: minioadmin
      LAKE_S3_SECRET_KEY: minioadmin
      LAKE_S3_USE_SSL: "false"
    command: standalone
    volumes:
      - airflow-data:/opt/airflow
      - ../../pipeline/airflow/dags:/opt/airflow/dags
      - ../../pipeline/dbt:/opt/dbt
    networks:
      - kafka-net
```

Add `airflow-data:` to the top-level `volumes:` block.

- [ ] **Step 3: Write dbt project + profile**

`pipeline/dbt/dbt_project.yml`:

```yaml
name: tiktok_lakehouse
version: "1.0.0"
profile: tiktok_lakehouse

model-paths: ["models"]
seed-paths: ["seeds"]
macro-paths: ["macros"]

models:
  tiktok_lakehouse:
    staging:
      +materialized: view
    silver:
      +materialized: external

seeds:
  tiktok_lakehouse:
    seed_bronze_sample:
      +column_types:
        raw_json: varchar
        kafka_topic: varchar
        kafka_partition: integer
        kafka_offset: bigint
        ingested_at: timestamp
        ingest_date: date
```

`pipeline/dbt/profiles.yml`:

```yaml
tiktok_lakehouse:
  target: prod
  outputs:
    prod:
      type: duckdb
      path: /tmp/tiktok_lakehouse.duckdb
      threads: 4
      extensions:
        - httpfs
        - parquet
        - delta
        - postgres
      secrets:
        - type: s3
          key_id: "{{ env_var('LAKE_S3_ACCESS_KEY', 'minioadmin') }}"
          secret: "{{ env_var('LAKE_S3_SECRET_KEY', 'minioadmin') }}"
          endpoint: "{{ env_var('LAKE_S3_HOST', 'minio:9000') }}"
          use_ssl: "{{ env_var('LAKE_S3_USE_SSL', 'false') }}"
          url_style: path
      external_root: "s3://lake/silver"
      attach:
        - path: "dbname=gold host=postgres port=5432 user=gold password=gold"
          type: postgres
          alias: pg
```

- [ ] **Step 4: Write the seed fixture**

`pipeline/dbt/seeds/seed_bronze_sample.csv` (4 rows: v1 twice — old + rescrape with higher stats, v2 once, one broken row):

```csv
raw_json,kafka_topic,kafka_partition,kafka_offset,ingested_at,ingest_date
"{""video_id"":""v1"",""title"":""Persib menang"",""create_time"":1751500000,""hashtags"":[""persib"",""bola""],""is_ad"":false,""author"":{""author_id"":""a1"",""unique_id"":""persib"",""nickname"":""Persib""},""music"":{""music_id"":""m1"",""title"":""anthem""},""video"":{""video_id"":""v1"",""duration"":30},""stats"":{""digg_count"":100,""share_count"":10,""comment_count"":5,""play_count"":1000}}",tiktok.posts.raw,0,0,2026-07-05 10:00:00,2026-07-05
"{""video_id"":""v1"",""title"":""Persib menang (rescrape)"",""create_time"":1751500000,""hashtags"":[""persib"",""bola""],""is_ad"":false,""author"":{""author_id"":""a1"",""unique_id"":""persib"",""nickname"":""Persib""},""music"":{""music_id"":""m1"",""title"":""anthem""},""video"":{""video_id"":""v1"",""duration"":30},""stats"":{""digg_count"":150,""share_count"":12,""comment_count"":7,""play_count"":1500}}",tiktok.posts.raw,0,1,2026-07-05 12:00:00,2026-07-05
"{""video_id"":""v2"",""title"":""Latihan tim"",""create_time"":1751586400,""hashtags"":[""bola""],""is_ad"":false,""author"":{""author_id"":""a2"",""unique_id"":""coach"",""nickname"":""Coach""},""stats"":{""digg_count"":50,""share_count"":2,""comment_count"":1,""play_count"":300}}",tiktok.posts.raw,0,2,2026-07-06 09:00:00,2026-07-06
"not-a-json",tiktok.posts.raw,0,3,2026-07-06 09:05:00,2026-07-06
```

- [ ] **Step 5: Write staging model**

`pipeline/dbt/models/staging/stg_tiktok_posts.sql`:

```sql
{% if var('use_seed', false) %}

select
    raw_json,
    kafka_topic,
    kafka_partition,
    kafka_offset,
    ingested_at,
    ingest_date
from {{ ref('seed_bronze_sample') }}

{% else %}

select
    raw_json,
    kafka_topic,
    kafka_partition,
    kafka_offset,
    ingested_at,
    ingest_date
from delta_scan('{{ env_var("LAKE_BRONZE_PATH_S3", "s3://lake/bronze/tiktok_posts") }}')

{% endif %}
```

- [ ] **Step 6: Write silver models + tests**

`pipeline/dbt/models/silver/silver_tiktok_posts.sql`:

```sql
with parsed as (

    select
        json_extract_string(raw_json, '$.video_id')                                     as video_id,
        json_extract_string(raw_json, '$.title')                                        as title,
        json_extract_string(raw_json, '$.desc')                                         as description,
        to_timestamp(try_cast(json_extract_string(raw_json, '$.create_time') as bigint)) as created_at,
        cast(json_extract(raw_json, '$.hashtags') as varchar)                            as hashtags_json,
        coalesce(try_cast(json_extract_string(raw_json, '$.is_ad') as boolean), false)   as is_ad,
        json_extract_string(raw_json, '$.author.author_id')                              as author_id,
        json_extract_string(raw_json, '$.author.unique_id')                              as author_unique_id,
        json_extract_string(raw_json, '$.author.nickname')                               as author_nickname,
        json_extract_string(raw_json, '$.music.music_id')                                as music_id,
        json_extract_string(raw_json, '$.music.title')                                   as music_title,
        try_cast(json_extract_string(raw_json, '$.video.duration') as integer)           as video_duration_s,
        try_cast(json_extract_string(raw_json, '$.stats.digg_count') as bigint)          as digg_count,
        try_cast(json_extract_string(raw_json, '$.stats.share_count') as bigint)         as share_count,
        try_cast(json_extract_string(raw_json, '$.stats.comment_count') as bigint)       as comment_count,
        try_cast(json_extract_string(raw_json, '$.stats.play_count') as bigint)          as play_count,
        ingested_at
    from {{ ref('stg_tiktok_posts') }}
    where json_valid(raw_json)

)

select
    *,
    coalesce(cast(created_at as date), cast(ingested_at as date)) as post_date
from parsed
where video_id is not null
qualify row_number() over (partition by video_id order by ingested_at desc) = 1
```

`pipeline/dbt/models/silver/silver_rejects.sql`:

```sql
select
    raw_json,
    kafka_topic,
    kafka_partition,
    kafka_offset,
    ingested_at,
    case
        when not json_valid(raw_json) then 'invalid_json'
        else 'missing_video_id'
    end as reject_reason
from {{ ref('stg_tiktok_posts') }}
where not json_valid(raw_json)
   or json_extract_string(raw_json, '$.video_id') is null
```

`pipeline/dbt/models/silver/schema.yml`:

```yaml
version: 2

models:
  - name: silver_tiktok_posts
    description: Deduplicated, flattened TikTok posts (latest scrape per video_id).
    columns:
      - name: video_id
        tests:
          - not_null
          - unique
      - name: post_date
        tests:
          - not_null
  - name: silver_rejects
    description: Bronze rows that failed parsing — never silently dropped.
    columns:
      - name: reject_reason
        tests:
          - not_null
          - accepted_values:
              values: ['invalid_json', 'missing_video_id']
```

- [ ] **Step 7: Build airflow image, run dbt with the seed fixture**

```bash
docker compose -f source/deployment/compose.yaml build airflow
docker compose -f source/deployment/compose.yaml run --rm airflow bash -c "cd /opt/dbt && dbt seed --profiles-dir . && dbt run --vars 'use_seed: true' --profiles-dir . && dbt test --vars 'use_seed: true' --profiles-dir ."
```
Expected: `dbt run` completes 3 models; `dbt test` all PASS. Silver has exactly 2 rows (v1 rescrape wins dedup, v2), rejects has exactly 1 row (`invalid_json`).

- [ ] **Step 8: Run dbt against real bronze data (from Task 3)**

```bash
docker compose -f source/deployment/compose.yaml run --rm airflow bash -c "cd /opt/dbt && dbt run --profiles-dir . && dbt test --profiles-dir ."
```
Expected: PASS; then verify the Parquet landed:

```bash
docker run --rm --network deployment_kafka-net --entrypoint /bin/sh minio/mc:latest -c "mc alias set local http://minio:9000 minioadmin minioadmin >/dev/null && mc ls local/lake/silver/"
```
Expected: `silver_tiktok_posts.parquet` and `silver_rejects.parquet` listed.

- [ ] **Step 9: Commit**

```bash
git add pipeline/dbt pipeline/airflow/Dockerfile source/deployment/compose.yaml
git commit -m "feat(silver): dbt+DuckDB models reading bronze Delta, writing Parquet to MinIO"
```

---

### Task 5: Gold models → Postgres

**Files:**
- Create: `pipeline/dbt/macros/generate_schema_name.sql`
- Create: `pipeline/dbt/models/gold/daily_hashtag_trends.sql`
- Create: `pipeline/dbt/models/gold/top_creators.sql`
- Create: `pipeline/dbt/models/gold/post_engagement_daily.sql`
- Create: `pipeline/dbt/models/gold/schema.yml`
- Modify: `pipeline/dbt/dbt_project.yml` (gold config)

**Interfaces:**
- Consumes: `ref('silver_tiktok_posts')` columns from Task 4; Postgres attached as `pg` (Task 4 profile).
- Produces: Postgres tables `gold.daily_hashtag_trends (post_date, hashtag, post_count, total_engagement, total_plays)`, `gold.top_creators (author_unique_id, nickname, post_count, total_engagement, total_plays, engagement_rank)`, `gold.post_engagement_daily (post_date, video_id, title, author_unique_id, digg_count, share_count, comment_count, play_count, engagement)`.

- [ ] **Step 1: Add gold config to dbt_project.yml**

In `pipeline/dbt/dbt_project.yml`, extend the `models:` block:

```yaml
models:
  tiktok_lakehouse:
    staging:
      +materialized: view
    silver:
      +materialized: external
    gold:
      +materialized: table
      +database: pg
      +schema: gold
```

- [ ] **Step 2: Add schema-name macro (avoid dbt's `main_gold` prefixing)**

`pipeline/dbt/macros/generate_schema_name.sql`:

```sql
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
```

- [ ] **Step 3: Write gold models**

`pipeline/dbt/models/gold/daily_hashtag_trends.sql`:

```sql
with exploded as (

    select
        post_date,
        unnest(from_json(hashtags_json, '["varchar"]')) as hashtag,
        digg_count,
        share_count,
        comment_count,
        play_count
    from {{ ref('silver_tiktok_posts') }}
    where hashtags_json is not null

)

select
    post_date,
    lower(hashtag)                                              as hashtag,
    count(*)                                                    as post_count,
    sum(coalesce(digg_count, 0) + coalesce(share_count, 0)
        + coalesce(comment_count, 0))                           as total_engagement,
    sum(coalesce(play_count, 0))                                as total_plays
from exploded
group by 1, 2
```

`pipeline/dbt/models/gold/top_creators.sql`:

```sql
select
    author_unique_id,
    any_value(author_nickname)                                  as nickname,
    count(*)                                                    as post_count,
    sum(coalesce(digg_count, 0) + coalesce(share_count, 0)
        + coalesce(comment_count, 0))                           as total_engagement,
    sum(coalesce(play_count, 0))                                as total_plays,
    rank() over (
        order by sum(coalesce(digg_count, 0) + coalesce(share_count, 0)
                     + coalesce(comment_count, 0)) desc
    )                                                           as engagement_rank
from {{ ref('silver_tiktok_posts') }}
where author_unique_id is not null
group by author_unique_id
```

`pipeline/dbt/models/gold/post_engagement_daily.sql`:

```sql
select
    post_date,
    video_id,
    title,
    author_unique_id,
    coalesce(digg_count, 0)                                     as digg_count,
    coalesce(share_count, 0)                                    as share_count,
    coalesce(comment_count, 0)                                  as comment_count,
    coalesce(play_count, 0)                                     as play_count,
    coalesce(digg_count, 0) + coalesce(share_count, 0)
        + coalesce(comment_count, 0)                            as engagement
from {{ ref('silver_tiktok_posts') }}
```

`pipeline/dbt/models/gold/schema.yml`:

```yaml
version: 2

models:
  - name: daily_hashtag_trends
    columns:
      - name: hashtag
        tests:
          - not_null
      - name: post_date
        tests:
          - not_null
  - name: top_creators
    columns:
      - name: author_unique_id
        tests:
          - not_null
          - unique
  - name: post_engagement_daily
    columns:
      - name: video_id
        tests:
          - not_null
          - unique
```

- [ ] **Step 4: Run with seed fixture and verify expected aggregates**

```bash
docker compose -f source/deployment/compose.yaml run --rm airflow bash -c "cd /opt/dbt && dbt run --vars 'use_seed: true' --profiles-dir . && dbt test --vars 'use_seed: true' --profiles-dir ."
```
Expected: 6 models run, all tests PASS.

```bash
docker exec postgres psql -U gold -d gold -c "select hashtag, post_count from gold.daily_hashtag_trends order by hashtag;"
```
Expected (from seed): `bola` appears with post_count 2 (v1 + v2), `persib` with post_count 1 (v1 only, deduped).

```bash
docker exec postgres psql -U gold -d gold -c "select author_unique_id, engagement_rank from gold.top_creators order by engagement_rank;"
```
Expected: `persib` rank 1 (engagement 169), `coach` rank 2 (engagement 53).

- [ ] **Step 5: Run against real bronze data**

```bash
docker compose -f source/deployment/compose.yaml run --rm airflow bash -c "cd /opt/dbt && dbt run --profiles-dir . && dbt test --profiles-dir ."
docker exec postgres psql -U gold -d gold -c "select count(*) from gold.post_engagement_daily;"
```
Expected: count > 0 (matches Task 3 scraped posts).

- [ ] **Step 6: Commit**

```bash
git add pipeline/dbt
git commit -m "feat(gold): dbt aggregate models served from Postgres"
```

---

### Task 6: Airflow DAG (hourly dbt run → dbt test)

**Files:**
- Create: `pipeline/airflow/dags/medallion_hourly.py`

**Interfaces:**
- Consumes: dbt project mounted at `/opt/dbt` inside the airflow container (Task 4 compose volumes).
- Produces: DAG `medallion_hourly` with tasks `dbt_run >> dbt_test`, schedule `@hourly`.

- [ ] **Step 1: Write the DAG**

`pipeline/airflow/dags/medallion_hourly.py`:

```python
"""Hourly medallion pipeline: dbt run (silver + gold) then dbt test."""

from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator

DBT_DIR = "/opt/dbt"

with DAG(
    dag_id="medallion_hourly",
    description="bronze (streaming) -> silver -> gold via dbt",
    start_date=datetime(2026, 1, 1),
    schedule="@hourly",
    catchup=False,
    default_args={"retries": 1},
) as dag:
    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=f"cd {DBT_DIR} && dbt run --profiles-dir {DBT_DIR}",
    )
    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=f"cd {DBT_DIR} && dbt test --profiles-dir {DBT_DIR}",
    )
    dbt_run >> dbt_test
```

- [ ] **Step 2: Start Airflow and verify the DAG parses**

```bash
docker compose -f source/deployment/compose.yaml up -d airflow
docker compose -f source/deployment/compose.yaml exec airflow airflow dags list
```
Expected: `medallion_hourly` listed with no import errors (`airflow dags list-import-errors` must be empty).

- [ ] **Step 3: Execute the DAG once end-to-end**

```bash
docker compose -f source/deployment/compose.yaml exec airflow airflow dags test medallion_hourly
```
Expected: both tasks `dbt_run` and `dbt_test` finish with state SUCCESS.

Also verify UI loads: open http://localhost:8080 (admin/admin), DAG `medallion_hourly` visible.

- [ ] **Step 4: Commit**

```bash
git add pipeline/airflow/dags
git commit -m "feat(orchestration): hourly Airflow DAG for dbt run + test"
```

---

### Task 7: README + housekeeping

**Files:**
- Modify: `README.md`
- Modify: `.gitignore`

**Interfaces:**
- Consumes: everything built in Tasks 1–6.
- Produces: portfolio-facing documentation.

- [ ] **Step 1: Extend .gitignore**

Append to root `.gitignore`:

```gitignore
# dbt / duckdb artifacts
pipeline/dbt/target/
pipeline/dbt/dbt_packages/
pipeline/dbt/logs/
*.duckdb
```

- [ ] **Step 2: Rewrite README around the medallion story**

Update `README.md`:

1. Change the tagline to: **"End-to-end medallion lakehouse for TikTok data — crawler → Kafka → Spark/Delta bronze → dbt/DuckDB silver → Postgres gold, orchestrated by Airflow."**
2. Add a **"Medallion Architecture"** section right after Overview containing this diagram and table:

````markdown
## Medallion Architecture

```
TikTok API ──▶ Crawler (this repo) ──▶ Kafka topic: tiktok.posts.raw
                                            │
                                            ▼
                              ┌─────────────────────────────┐
                              │ BRONZE — Spark Structured    │
                              │ Streaming → Delta Lake       │
                              │ s3a://lake/bronze/…  (MinIO) │
                              │ raw JSON + ingest metadata   │
                              └──────────────┬──────────────┘
                                             ▼
                              ┌─────────────────────────────┐
                              │ SILVER — dbt + DuckDB        │
                              │ dedup, flatten, typed        │
                              │ s3://lake/silver/*.parquet   │
                              │ bad rows → silver_rejects    │
                              └──────────────┬──────────────┘
                                             ▼
                              ┌─────────────────────────────┐
                              │ GOLD — dbt → Postgres        │
                              │ daily_hashtag_trends         │
                              │ top_creators                 │
                              │ post_engagement_daily        │
                              └─────────────────────────────┘
                              Orchestration: Airflow (hourly dbt run → dbt test)
```

| Layer | Storage | Tech | Guarantees |
|-------|---------|------|-----------|
| Bronze | Delta Lake on MinIO (S3-compatible) | Spark Structured Streaming | Append-only, exactly-once (checkpointed), partitioned by ingest_date |
| Silver | Parquet on MinIO | dbt + DuckDB | Deduped by video_id (latest wins), typed, rejects quarantined |
| Gold | Postgres | dbt + DuckDB (postgres attach) | Small serving tables, dbt-tested |

The S3 endpoint is config-driven (`LAKE_S3_*` env vars) — point it at MinIO (default), AWS S3, or any on-prem S3-compatible store without code changes.
````

3. Add a **"Run the lakehouse"** subsection under Quick Start:

````markdown
### Run the lakehouse (medallion pipeline)

```bash
# 1. Start the stack (skip ES/Kibana if RAM is tight)
docker compose -f source/deployment/compose.yaml up -d zookeeper kafka minio minio-init postgres bronze airflow

# 2. Feed it: crawl into Kafka
cd source && python main.py crawler --mode full --keyword "persib" -d kafka -o tiktok.posts.raw && cd ..

# 3. Bronze lands automatically (streaming, ~30s trigger). Transform to silver+gold:
docker compose -f source/deployment/compose.yaml exec airflow airflow dags test medallion_hourly

# 4. Inspect the results
docker exec postgres psql -U gold -d gold -c "select * from gold.daily_hashtag_trends order by total_engagement desc limit 10;"
```

- MinIO console: http://localhost:9001 (minioadmin/minioadmin) — browse bronze Delta + silver Parquet
- Airflow UI: http://localhost:8080 (admin/admin) — `medallion_hourly` DAG
````

4. Update the **Project Structure** tree to include the `pipeline/` directory (bronze / dbt / airflow subtrees as built in Tasks 2–6).

- [ ] **Step 3: Verify docs match reality**

Run every command in the new "Run the lakehouse" section verbatim; each must succeed as documented.

- [ ] **Step 4: Commit**

```bash
git add README.md .gitignore
git commit -m "docs: medallion lakehouse architecture, quickstart, project tree"
```
