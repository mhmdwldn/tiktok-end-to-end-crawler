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
