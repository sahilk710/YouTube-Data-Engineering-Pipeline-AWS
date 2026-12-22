import json
import os
import logging
from datetime import datetime, timezone
from urllib.parse import unquote_plus

import boto3
import pandas as pd
import awswrangler as wr

logger = logging.getLogger()
logger.setLevel(logging.INFO)

s3 = boto3.client("s3")

BRONZE_BUCKET = os.environ["S3_BUCKET_BRONZE"]
SILVER_BUCKET = os.environ["S3_BUCKET_SILVER"]
GLUE_DB = os.environ["GLUE_DB_SILVER"]

SOURCE_PREFIX = "youtube/live_api/"


def process_file(bucket, key):

    if bucket != BRONZE_BUCKET:
        raise ValueError("Unexpected source bucket")

    if not key.startswith(SOURCE_PREFIX):
        raise ValueError("Unexpected source prefix")

    if not key.endswith(".json"):
        return {"status": "skipped", "key": key}

    logger.info(f"Processing s3://{bucket}/{key}")

    response = s3.get_object(
        Bucket=bucket,
        Key=key
    )

    raw = json.loads(response["Body"].read())

    if not isinstance(raw.get("items"), list):
        raise ValueError("Invalid YouTube API response")

    df = pd.json_normalize(raw["items"])

    if df.empty:
        return {"status": "empty", "key": key}

    # Extract partitions from Bronze S3 path
    partitions = dict(
        part.split("=", 1)
        for part in key.split("/")
        if "=" in part
    )

    region = partitions["region"]
    date = partitions["date"]
    hour = partitions["hour"]

    ingestion_id = key.split("/")[-1].removesuffix(".json")

    # Transform category reference data
    if key.startswith(
        SOURCE_PREFIX + "raw_statistics_reference_data/"
    ):

        table = "live_reference_data"
        folder = "reference_data"
        primary_key = "category_id"

        df = df.rename(columns={
            "id": "category_id",
            "snippet.title": "category_title",
            "snippet.channelId": "channel_id",
            "snippet.assignable": "assignable"
        })

        columns = [
            "category_id",
            "category_title",
            "channel_id",
            "assignable"
        ]

        numeric_columns = ["category_id"]

        required = ["category_id", "category_title"]

    # Transform trending video statistics
    elif key.startswith(
        SOURCE_PREFIX + "raw_statistics/"
    ):

        table = "live_video_statistics"
        folder = "statistics"
        primary_key = "video_id"

        df = df.rename(columns={
            "id": "video_id",
            "snippet.title": "title",
            "snippet.channelId": "channel_id",
            "snippet.channelTitle": "channel_title",
            "snippet.categoryId": "category_id",
            "snippet.publishedAt": "published_at",
            "snippet.description": "description",
            "statistics.viewCount": "view_count",
            "statistics.likeCount": "like_count",
            "statistics.commentCount": "comment_count",
            "contentDetails.duration": "duration"
        })

        columns = [
            "video_id",
            "title",
            "channel_id",
            "channel_title",
            "category_id",
            "published_at",
            "description",
            "view_count",
            "like_count",
            "comment_count",
            "duration"
        ]

        numeric_columns = [
            "category_id",
            "view_count",
            "like_count",
            "comment_count"
        ]

        required = ["video_id", "title", "category_id"]

    else:
        raise ValueError(f"Unsupported source: {key}")

    # Validate required columns
    missing = set(required) - set(df.columns)

    if missing:
        raise ValueError(f"Missing columns: {missing}")

    # Handle optional fields
    df = df.reindex(columns=columns)

    # Standardize data types
    for col in numeric_columns:

        df[col] = pd.to_numeric(
            df[col],
            errors="coerce"
        ).astype("Int64")

    for col in columns:

        if col not in numeric_columns and col != "assignable":
            df[col] = df[col].astype("string")

    if "assignable" in df.columns:
        df["assignable"] = df["assignable"].astype("boolean")

    # Data quality validation
    df = df.dropna(subset=required)

    df = df[df["category_id"] > 0]

    df = df.drop_duplicates(
        subset=[primary_key],
        keep="last"
    ).copy()

    if df.empty:
        raise ValueError("No valid records after cleaning")

    # Add partition and ingestion metadata
    df["region"] = region
    df["date"] = date
    df["hour"] = hour
    df["ingestion_id"] = ingestion_id
    df["_source_file"] = key

    df["_ingestion_timestamp"] = (
        response.get("Metadata", {}).get("ingestion_timestamp")
    )

    df["_transformation_timestamp"] = (
        datetime.now(timezone.utc).isoformat()
    )

    # Write to Silver and register in Glue
    output_path = (
        f"s3://{SILVER_BUCKET}/youtube/live_api/{folder}/"
    )

    dtype = {
        col: "bigint"
        for col in numeric_columns
    }

    result = wr.s3.to_parquet(
        df=df,
        path=output_path,
        dataset=True,
        database=GLUE_DB,
        table=table,
        partition_cols=[
            "region",
            "date",
            "hour",
            "ingestion_id"
        ],
        mode="overwrite_partitions",
        compression="snappy",
        schema_evolution=True,
        index=False,
        dtype=dtype
    )

    return {
        "status": "success",
        "table": table,
        "region": region,
        "rows": len(df),
        "output_files": result["paths"]
    }


def lambda_handler(event, context):

    objects = []

    # Automatic S3 trigger
    if "Records" in event:

        for record in event["Records"]:

            objects.append((
                record["s3"]["bucket"]["name"],
                unquote_plus(
                    record["s3"]["object"]["key"]
                )
            ))

    # Process one file manually
    elif "key" in event:

        objects.append((
            BRONZE_BUCKET,
            event["key"]
        ))

    # Process all existing live API files
    elif event.get("process_all") is True:

        paginator = s3.get_paginator("list_objects_v2")

        for page in paginator.paginate(
            Bucket=BRONZE_BUCKET,
            Prefix=SOURCE_PREFIX
        ):

            for obj in page.get("Contents", []):

                if obj["Key"].endswith(".json"):

                    objects.append((
                        BRONZE_BUCKET,
                        obj["Key"]
                    ))

    else:
        raise ValueError("Unsupported event")

    if not objects:
        raise ValueError("No source files found")

    processed = []
    failed = []

    for bucket, key in objects:

        try:

            processed.append(
                process_file(bucket, key)
            )

        except Exception as e:

            logger.exception(f"Failed: {key}")

            failed.append({
                "key": key,
                "error": str(e)
            })

    if failed:
        raise RuntimeError(json.dumps(failed))

    return {
        "statusCode": 200,
        "files_processed": sum(
            item["status"] == "success"
            for item in processed
        ),
        "total_rows": sum(
            item.get("rows", 0)
            for item in processed
        ),
        "processed": processed
    }