import json
import os
import logging
from datetime import datetime, timezone
from urllib.request import urlopen, Request
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode

import boto3

logger = logging.getLogger()
logger.setLevel(logging.INFO)

s3_client = boto3.client("s3")
sns_client = boto3.client("sns")

# Configuration
YOUTUBE_API_KEY = os.environ["YOUTUBE_API_KEY"]

BUCKET = os.environ.get(
    "S3_BUCKET_BRONZE",
    "yt-data-pipeline-bronze-dev-sahil"
)

REGIONS = [
    r.strip().upper()
    for r in os.environ.get(
        "YOUTUBE_REGIONS",
        "US,GB,CA,DE,FR,IN,JP,KR,MX,RU"
    ).split(",")
    if r.strip()
]

SNS_TOPIC = os.environ.get("SNS_ALERT_TOPIC_ARN", "")
API_BASE = "https://www.googleapis.com/youtube/v3"
MAX_RESULTS = 50


# Call YouTube API
def fetch_api(endpoint, params):

    params["key"] = API_KEY
    url = f"{API_BASE}/{endpoint}?{urlencode(params)}"

    request = Request(
        url,
        headers={"Accept": "application/json"}
    )

    try:
        with urlopen(request, timeout=30) as response:
            return json.loads(response.read())

    except HTTPError as e:
        raise RuntimeError(
            f"YouTube API HTTP error: {e.code}"
        ) from None

    except URLError:
        raise RuntimeError(
            "YouTube API connection failed"
        ) from None


# Fetch popular videos
def fetch_trending_videos(region):

    return fetch_api("videos", {
        "part": "snippet,statistics,contentDetails",
        "chart": "mostPopular",
        "regionCode": region.upper(),
        "maxResults": MAX_RESULTS
    })


# Fetch category reference data
def fetch_video_categories(region):

    return fetch_api("videoCategories", {
        "part": "snippet",
        "regionCode": region.upper()
    })


# Write raw JSON to Bronze
def write_to_s3(data, key, timestamp):

    s3_client.put_object(
        Bucket=BUCKET,
        Key=key,
        Body=json.dumps(
            data,
            ensure_ascii=False
        ).encode("utf-8"),
        ContentType="application/json",
        Metadata={
            "ingestion_timestamp": timestamp,
            "source": "youtube_data_api_v3"
        }
    )

    logger.info(f"Written: s3://{BUCKET}/{key}")


# Optional SNS notification
def send_alert(subject, message):

    if SNS_TOPIC:
        try:
            sns_client.publish(
                TopicArn=SNS_TOPIC,
                Subject=subject[:100],
                Message=message
            )
        except Exception:
            logger.exception("SNS notification failed")


# Lambda handler
def lambda_handler(event, context):

    now = datetime.now(timezone.utc)

    date_partition = now.strftime("%Y-%m-%d")
    hour_partition = now.strftime("%H")
    ingestion_id = now.strftime("%Y%m%d_%H%M%S_%f")

    results = {
        "success": [],
        "failed": []
    }

    for region in REGIONS:

        logger.info(f"Processing region: {region}")

        sources = [
            (
                "trending",
                fetch_trending_videos,
                "raw_statistics"
            ),
            (
                "categories",
                fetch_video_categories,
                "raw_statistics_reference_data"
            )
        ]

        for data_type, fetch_function, prefix in sources:

            try:

                data = fetch_function(region)

                if not isinstance(data.get("items"), list):
                    raise ValueError("Invalid API response")

                record_count = len(data["items"])

                s3_key = (
                    f"youtube/live_api/{prefix}/"
                    f"region={region.lower()}/"
                    f"date={date_partition}/"
                    f"hour={hour_partition}/"
                    f"{ingestion_id}.json"
                )

                write_to_s3(
                    data,
                    s3_key,
                    now.isoformat()
                )

                results["success"].append({
                    "region": region,
                    "type": data_type,
                    "records": record_count,
                    "key": s3_key
                })

            except Exception as e:

                logger.error(
                    f"Failed: {region}/{data_type}: {e}"
                )

                results["failed"].append({
                    "region": region,
                    "type": data_type,
                    "error": str(e)
                })

    logger.info(json.dumps(results))

    if results["failed"]:

        send_alert(
            subject="[YT Pipeline] API ingestion failure",
            message=json.dumps(results, indent=2)
        )

        raise RuntimeError(
            json.dumps(results["failed"])
        )

    return {
        "statusCode": 200,
        "ingestion_id": ingestion_id,
        "files_created": len(results["success"]),
        "results": results
    }