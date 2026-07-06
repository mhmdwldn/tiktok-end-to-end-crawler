with parsed as (

    select
        json_extract_string(raw_json, '$.video_id')                                     as video_id,
        json_extract_string(raw_json, '$.title')                                        as title,
        json_extract_string(raw_json, '$.desc')                                         as description,
        to_timestamp(try_cast(json_extract_string(raw_json, '$.create_time') as bigint)) as created_at,
<<<<<<< HEAD
        -- real messages ship hashtags as [] and inline the tags as "#tag" tokens in title; seed fixture
        -- ships a populated $.hashtags array with no inline tags, so prefer the array and fall back to title
        case
            when json_array_length(json_extract(raw_json, '$.hashtags')) > 0
                then cast(json_extract(raw_json, '$.hashtags') as varchar)
            else to_json(list_transform(
                regexp_extract_all(coalesce(json_extract_string(raw_json, '$.title'), ''), '#([^#\s]+)', 1),
                t -> lower(t)
            ))
        end                                                                              as hashtags_json,
=======
        cast(json_extract(raw_json, '$.hashtags') as varchar)                            as hashtags_json,
>>>>>>> 66304ba (feat(silver): dbt+DuckDB models reading bronze Delta, writing Parquet to MinIO)
        coalesce(try_cast(json_extract_string(raw_json, '$.is_ad') as boolean), false)   as is_ad,
        json_extract_string(raw_json, '$.author.author_id')                              as author_id,
        json_extract_string(raw_json, '$.author.unique_id')                              as author_unique_id,
        json_extract_string(raw_json, '$.author.nickname')                               as author_nickname,
        json_extract_string(raw_json, '$.music.music_id')                                as music_id,
        json_extract_string(raw_json, '$.music.title')                                   as music_title,
        try_cast(json_extract_string(raw_json, '$.video.duration') as integer)           as video_duration_s,
<<<<<<< HEAD
        -- real messages carry the true engagement counts at the top level and leave $.stats zeroed;
        -- seed fixture is the opposite (populated $.stats, no top-level counts), so prefer top-level
        coalesce(
            try_cast(json_extract_string(raw_json, '$.digg_count') as bigint),
            try_cast(json_extract_string(raw_json, '$.stats.digg_count') as bigint)
        )                                                                                as digg_count,
        coalesce(
            try_cast(json_extract_string(raw_json, '$.share_count') as bigint),
            try_cast(json_extract_string(raw_json, '$.stats.share_count') as bigint)
        )                                                                                as share_count,
        coalesce(
            try_cast(json_extract_string(raw_json, '$.comment_count') as bigint),
            try_cast(json_extract_string(raw_json, '$.stats.comment_count') as bigint)
        )                                                                                as comment_count,
        coalesce(
            try_cast(json_extract_string(raw_json, '$.play_count') as bigint),
            try_cast(json_extract_string(raw_json, '$.stats.play_count') as bigint)
        )                                                                                as play_count,
        ingested_at,
        kafka_offset
=======
        try_cast(json_extract_string(raw_json, '$.stats.digg_count') as bigint)          as digg_count,
        try_cast(json_extract_string(raw_json, '$.stats.share_count') as bigint)         as share_count,
        try_cast(json_extract_string(raw_json, '$.stats.comment_count') as bigint)       as comment_count,
        try_cast(json_extract_string(raw_json, '$.stats.play_count') as bigint)          as play_count,
        ingested_at
>>>>>>> 66304ba (feat(silver): dbt+DuckDB models reading bronze Delta, writing Parquet to MinIO)
    from {{ ref('stg_tiktok_posts') }}
    where json_valid(raw_json)

)

select
<<<<<<< HEAD
    * exclude (kafka_offset),
    coalesce(cast(created_at as date), cast(ingested_at as date)) as post_date
from parsed
where video_id is not null
qualify row_number() over (partition by video_id order by ingested_at desc, kafka_offset desc) = 1
=======
    *,
    coalesce(cast(created_at as date), cast(ingested_at as date)) as post_date
from parsed
where video_id is not null
qualify row_number() over (partition by video_id order by ingested_at desc) = 1
>>>>>>> 66304ba (feat(silver): dbt+DuckDB models reading bronze Delta, writing Parquet to MinIO)
