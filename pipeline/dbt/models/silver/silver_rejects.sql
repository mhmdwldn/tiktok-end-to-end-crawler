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
