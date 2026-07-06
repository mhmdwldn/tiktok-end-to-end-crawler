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
