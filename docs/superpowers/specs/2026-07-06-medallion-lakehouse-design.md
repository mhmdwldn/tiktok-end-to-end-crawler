# Medallion Lakehouse Pipeline — Design Spec

**Date:** 2026-07-06
**Status:** Approved for planning
**Goal:** Extend the existing TikTok crawler into a full end-to-end medallion architecture (bronze → silver → gold) portfolio project, reproducible with one `docker compose up`.

---

## Context

The repo today is an ingestion layer: TikTok API → Pydantic → output drivers (Kafka / Elasticsearch / file / stdout). Data ends at Kafka. There is no persistent raw store, no cleaning layer, no aggregation layer, and no orchestration.

This spec adds everything downstream of Kafka. **The existing crawler code is not modified.**

## Stack decisions (agreed with user)

| Concern | Choice | Rationale |
|---------|--------|-----------|
| Bronze ingestion | Spark Structured Streaming (PySpark) consuming Kafka | Strongest DE-job-market keyword; exactly-once via checkpointing |
| Bronze/silver storage | Delta Lake (bronze) + Parquet (silver) on MinIO | S3-compatible, runs locally, free; endpoint is config-driven so it can point at real AWS S3 or on-prem S3 |
| Silver/gold transforms | dbt with dbt-duckdb adapter | DuckDB reads Parquet/Delta straight from MinIO via S3 API; no extra query-engine service |
| Gold serving | Postgres, written by dbt-duckdb postgres plugin | Small aggregated tables belong in a serving DB consumers can query; raw data stays in the lake |
| Orchestration | Airflow (hourly DAG: dbt run → dbt test) | User already uses Airflow at work; top keyword in Indonesian DE job listings |

## Architecture

```
[existing crawler]
   TikTok API → Kafka topic: tiktok.posts.raw          (unchanged)
        │
        ▼
[BRONZE — new]
   Spark Structured Streaming job
   → Delta Lake at s3a://lake/bronze/tiktok_posts/
   → append-only raw JSON + metadata columns:
     ingested_at, kafka_topic, kafka_partition, kafka_offset, ingest_date (partition col)
   → checkpoint dir on MinIO (restart-safe, exactly-once into Delta)
   → runs continuously as a compose service, NOT an Airflow task
        │
        ▼
[SILVER — new]
   dbt + DuckDB models reading bronze from MinIO:
   → dedup by video_id keeping latest scrape
   → flatten nested structs (author, stats, music, video)
   → normalize types, convert unix timestamps to UTC timestamps
   → rows failing parse/validation land in silver_rejects (never silently dropped)
   → written back as Parquet to s3a://lake/silver/
        │
        ▼
[GOLD — new]
   dbt models aggregating silver, output to Postgres:
   → daily_hashtag_trends   (hashtag, date, post_count, total_engagement)
   → top_creators           (author, post_count, total engagement, ranked by engagement)
   → post_engagement_daily  (per-post daily engagement snapshot)
        │
        ▼
[ORCHESTRATION — new]
   Airflow DAG "medallion_hourly": dbt run → dbt test
   dbt tests (not_null, unique video_id, accepted ranges) gate the pipeline;
   failure = red task in Airflow UI
```

## New repo components

1. `pipeline/bronze/` — one PySpark structured-streaming job (Kafka → Delta on MinIO).
2. `pipeline/dbt/` — dbt project: `staging` (reads bronze) → `silver` → `gold` models, with schema tests.
3. `pipeline/airflow/dags/` — one simple DAG.
4. `source/deployment/compose.yaml` extended — adds MinIO, Spark, Postgres, Airflow alongside existing Kafka/ES/Kibana. One `docker compose up` brings up the whole stack.
5. README rewritten around the medallion story with an end-to-end diagram (crawl → gold tables in Postgres).

## Configuration

- S3 endpoint, credentials, bucket names: config-driven (env vars / config.yaml, same `TIKTOK_`-style pattern as existing code). Default targets local MinIO; can be pointed at AWS S3 or on-prem S3 without code changes.
- Postgres connection for gold: env-driven, defaults match compose services.

## Error handling & data quality

- Bad rows → `silver_rejects` model, visible and queryable.
- `dbt test` failures fail the Airflow task (visible in UI).
- Spark checkpointing prevents duplicate writes across restarts.

## Testing

- Keep existing 51 crawler tests untouched.
- Bronze job: one small pytest with a mocked/local batch read path (smoke: JSON in → Delta rows out with metadata columns).
- Silver/gold: dbt schema tests (not_null, unique, accepted_values) + one seed-based dbt test fixture so `dbt test` runs without live TikTok data.

## Explicitly out of scope (YAGNI)

- Elasticsearch/Kibana stay as a side channel for search, not part of the medallion flow.
- No schema registry, no Iceberg/catalog, no Great Expectations.
- No dashboard (phase 2 candidate: Metabase on Postgres).
- No changes to crawler CLI or controllers.
