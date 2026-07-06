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
