-- ============================================================
-- BRONZE, SILVER AND GOLD VALIDATION
-- ============================================================

SHOW TABLES IN yt_pipeline_bronze_dev;

SHOW TABLES IN yt_pipeline_silver_dev;

SHOW TABLES IN yt_pipeline_gold_dev;


-- Silver table row counts

SELECT 'historical_statistics' AS table_name, COUNT(*) AS total_rows
FROM yt_pipeline_silver_dev.clean_video_statistics

UNION ALL

SELECT 'historical_reference', COUNT(*)
FROM yt_pipeline_silver_dev.clean_reference_data

UNION ALL

SELECT 'live_statistics', COUNT(*)
FROM yt_pipeline_silver_dev.live_video_statistics

UNION ALL

SELECT 'live_reference', COUNT(*)
FROM yt_pipeline_silver_dev.live_reference_data;


-- Historical duplicate detection

SELECT video_id, region, date, COUNT(*) AS duplicate_count
FROM yt_pipeline_silver_dev.clean_video_statistics
GROUP BY video_id, region, date
HAVING COUNT(*) > 1;


-- Live duplicate detection

SELECT video_id, region, date, hour, ingestion_id,
       COUNT(*) AS duplicate_count
FROM yt_pipeline_silver_dev.live_video_statistics
GROUP BY video_id, region, date, hour, ingestion_id
HAVING COUNT(*) > 1;


-- Live ingestion freshness

SELECT region,
       MAX(TRY(FROM_ISO8601_TIMESTAMP(_ingestion_timestamp)))
           AS latest_ingestion
FROM yt_pipeline_silver_dev.live_video_statistics
GROUP BY region
ORDER BY region;


-- Gold table counts

SELECT 'trending_analytics' AS table_name, COUNT(*) AS total_rows
FROM yt_pipeline_gold_dev.trending_analytics

UNION ALL

SELECT 'channel_analytics', COUNT(*)
FROM yt_pipeline_gold_dev.channel_analytics

UNION ALL

SELECT 'category_analytics', COUNT(*)
FROM yt_pipeline_gold_dev.category_analytics;


-- Verify historical and live data coverage

SELECT data_source,
       COUNT(*) AS total_rows,
       COUNT(DISTINCT region) AS total_regions,
       MIN(trending_date) AS earliest_date,
       MAX(trending_date) AS latest_date
FROM yt_pipeline_gold_dev.trending_analytics
GROUP BY data_source;
