# AWS Resource Configuration

## AWS Region

us-east-1

## S3 Buckets

- Bronze: yt-data-pipeline-bronze-dev-sahil
- Silver: yt-data-pipeline-silver-dev-sahil
- Gold: yt-data-pipeline-gold-dev-sahil
- Scripts: yt-data-pipeline-script-dev-sahil

## Glue Databases

- yt_pipeline_bronze_dev
- yt_pipeline_silver_dev
- yt_pipeline_gold_dev

## Silver Tables

- clean_video_statistics
- clean_reference_data
- live_video_statistics
- live_reference_data

## Gold Tables

- trending_analytics
- channel_analytics
- category_analytics

## Lambda Functions

- yt-data-pipeline-youtube-ingestion-dev
- yt-data-pipeline-json-to-parquet-dev
- yt-data-pipeline-live-to-parquet-dev
- yt-data-pipeline-data-quality-dev

## Glue Jobs

- yt-data-pipeline-bronze-to-silver-dev
- yt-data-pipeline-silver-to-gold-dev

## Silver to Gold Job Parameters

--silver_database: yt_pipeline_silver_dev
--gold_bucket: yt-data-pipeline-gold-dev-sahil
--gold_database: yt_pipeline_gold_dev
--enable-glue-datacatalog: true
--job-bookmark-option: job-bookmark-disable

## Step Functions

yt-data-pipeline-orchestration-dev

## SNS Topic ARN

arn:aws:sns:us-east-1:<AWS_ACCOUNT_ID>:yt-data-pipeline-alerts-dev

## Athena

- Workgroup: primary
- Output: s3://buckettutorialg/athena-results/

## Deployment Notes

- Replace account ID placeholders before deployment.
- Replace S3 bucket names with your own globally unique names.
- Store the YouTube API key in Lambda environment variables.
- Never commit AWS credentials or API keys.
- SNS notifications are optional and not yet verified.
