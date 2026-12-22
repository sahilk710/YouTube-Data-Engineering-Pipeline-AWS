-- 1. Top 10 live channels in the United States

SELECT channel_title,
       total_videos,
       total_views,
       total_likes,
       avg_engagement_rate,
       rank_in_region
FROM yt_pipeline_gold_dev.channel_analytics
WHERE region = 'us'
  AND data_source = 'live_api'
ORDER BY rank_in_region
LIMIT 10;


-- 2. Daily trending performance by region

SELECT trending_date,
       region,
       data_source,
       total_videos,
       total_views,
       avg_engagement_rate
FROM yt_pipeline_gold_dev.trending_analytics
ORDER BY trending_date DESC, total_views DESC;


-- 3. Category popularity and view share

SELECT trending_date,
       category_name,
       region,
       video_count,
       total_views,
       view_share_pct
FROM yt_pipeline_gold_dev.category_analytics
WHERE data_source = 'live_api'
ORDER BY trending_date DESC, view_share_pct DESC;


-- 4. Highest engagement channels

SELECT channel_title,
       region,
       total_videos,
       avg_engagement_rate
FROM yt_pipeline_gold_dev.channel_analytics
WHERE data_source = 'live_api'
  AND total_videos >= 5
ORDER BY avg_engagement_rate DESC
LIMIT 20;


-- 5. Latest regional performance

WITH latest AS (
    SELECT region,
           MAX(trending_date) AS latest_date
    FROM yt_pipeline_gold_dev.trending_analytics
    WHERE data_source = 'live_api'
    GROUP BY region
)
SELECT t.region,
       t.total_videos,
       t.total_views,
       t.avg_engagement_rate
FROM yt_pipeline_gold_dev.trending_analytics t
JOIN latest l
  ON t.region = l.region
 AND t.trending_date = l.latest_date
WHERE t.data_source = 'live_api'
ORDER BY t.total_views DESC;


-- 6. Historical vs live engagement comparison

SELECT data_source,
       region,
       AVG(avg_engagement_rate) AS avg_daily_engagement,
       AVG(avg_views_per_video) AS avg_daily_views_per_video
FROM yt_pipeline_gold_dev.trending_analytics
GROUP BY data_source, region
ORDER BY region, data_source;
