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
