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
