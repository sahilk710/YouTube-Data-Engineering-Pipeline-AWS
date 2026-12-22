
import json
import os
import logging
from datetime import datetime, timezone
from urllib.parse import unquote_plus

import boto3
import awswrangler as wr
import pandas as pd

# Configuration
logger = logging.getLogger()
logger.setLevel(logging.INFO)

BRONZE_BUCKET = "yt-data-pipeline-bronze-dev-sahil"

SILVER_BUCKET = os.environ.get(
    "S3_BUCKET_SILVER",
    "yt-data-pipeline-script-dev-sahil"
)

GLUE_DB = os.environ.get(
    "GLUE_DB_SILVER",
    "yt_pipeline_silver_dev"
)

GLUE_TABLE = os.environ.get(
    "GLUE_TABLE_REFERENCE",
    "clean_reference_data"
)

SNS_TOPIC = os.environ.get("SNS_ALERT_TOPIC_ARN", "")

SOURCE_PREFIX = "youtube/raw_statistics_reference_data/"
SILVER_PATH = f"s3://{SILVER_BUCKET}/youtube/reference_data/"

s3_client = boto3.client("s3")
sns_client = boto3.client("sns")


# Read JSON from S3
def read_json_from_s3(bucket, key):

    response = s3_client.get_object(
        Bucket=bucket,
        Key=key
    )

    return json.loads(response["Body"].read())


# Validate and clean category data
def validate_category_data(df):

    if df.empty:
        raise ValueError("No category records found")

    required_cols = {"id", "snippet.title"}
    missing = required_cols - set(df.columns)

    if missing:
        raise ValueError(f"Missing required columns: {missing}")

    # Standardize column names
    df = df.rename(columns={
        "id": "category_id",
        "snippet.title": "category_title",
        "snippet.channelId": "channel_id",
        "snippet.assignable": "assignable"
    })

    df["category_id"] = pd.to_numeric(
        df["category_id"],
        errors="coerce"
    ).astype("Int64")

    df["category_title"] = (
        df["category_title"].astype("string").str.strip()
    )

    # Reject invalid required values
    invalid = (
        df["category_id"].isna()
        | (df["category_id"] <= 0)
        | df["category_title"].isna()
        | df["category_title"].eq("")
    )

    if invalid.any():
        raise ValueError(
            f"Found {invalid.sum()} invalid category records"
        )

    # Remove duplicate category records
    before = len(df)

    df = df.drop_duplicates(
        subset=["category_id"],
        keep="last"
    ).copy()

    logger.info(
        f"Removed {before - len(df)} duplicate records"
    )

    return df


# Optional SNS alert
def send_alert(subject, message):

    if SNS_TOPIC:
        try:
            sns_client.publish(
                TopicArn=SNS_TOPIC,
                Subject=subject[:100],
                Message=message
            )

        except Exception:
            logger.exception("Failed to send SNS alert")


# Process individual JSON file
def process_file(bucket, key):

    if bucket != BRONZE_BUCKET:
        raise ValueError(f"Unexpected source bucket: {bucket}")

    if not key.startswith(SOURCE_PREFIX):
        raise ValueError(f"Unexpected source prefix: {key}")

    if not key.lower().endswith(".json"):
        return {"key": key, "status": "skipped"}

    logger.info(f"Processing s3://{bucket}/{key}")

    # Extract regional partition
    region = next(
        (
            part.split("=", 1)[1].lower()
            for part in key.split("/")
            if part.startswith("region=")
        ),
        None
    )

    if region not in {
        "ca", "de", "fr", "gb", "in",
        "jp", "kr", "mx", "ru", "us"
    }:
        raise ValueError(f"Invalid or missing region: {region}")

    # Read and flatten JSON
    raw_data = read_json_from_s3(bucket, key)

    if not isinstance(raw_data, dict):
        raise ValueError("Expected a JSON object")

    if not isinstance(raw_data.get("items"), list):
        raise ValueError("Missing or invalid items array")

    df = pd.json_normalize(raw_data["items"])

    # Validate and clean
    df = validate_category_data(df)

    # Add metadata
    df["region"] = region
    df["_source_file"] = key
    df["_ingestion_timestamp"] = (
        datetime.now(timezone.utc).isoformat()
    )

    # Write partitioned Parquet and register in Glue
    response = wr.s3.to_parquet(
        df=df,
        path=SILVER_PATH,
        dataset=True,
        database=GLUE_DB,
        table=GLUE_TABLE,
        partition_cols=["region"],
        mode="overwrite_partitions",
        compression="snappy",
        schema_evolution=True,
        index=False,
        dtype={"category_id": "bigint"}
    )

    result = {
        "status": "success",
        "source": key,
        "region": region,
        "rows": len(df),
        "output_files": response["paths"]
    }

    logger.info(json.dumps(result))

    return result


# Lambda entry point
def lambda_handler(event, context):

    processed = []
    errors = []
    objects = []

    # Mode 1: S3 event trigger
    if "Records" in event:

        for record in event["Records"]:
            objects.append((
                record["s3"]["bucket"]["name"],
                unquote_plus(record["s3"]["object"]["key"])
            ))

    # Mode 2: Manually process a single file
    elif "key" in event:

        objects.append((BRONZE_BUCKET, event["key"]))

    # Mode 3: Process all existing reference JSON files
    elif event.get("process_all") is True:

        paginator = s3_client.get_paginator("list_objects_v2")

        for page in paginator.paginate(
            Bucket=BRONZE_BUCKET,
            Prefix=SOURCE_PREFIX
        ):
            for obj in page.get("Contents", []):
                if obj["Key"].lower().endswith(".json"):
                    objects.append((BRONZE_BUCKET, obj["Key"]))

    else:
        raise ValueError("Unsupported invocation event")

    if not objects:
        raise ValueError("No source objects found")

    # Process files
    for bucket, key in objects:

        try:
            processed.append(process_file(bucket, key))

        except Exception as e:

            logger.exception(f"Failed to process {key}")

            errors.append({
                "key": key,
                "error": str(e)
            })

    # Report failures and allow Lambda retries
    if errors:

        send_alert(
            subject="[YT Pipeline] Reference transformation failed",
            message=json.dumps(errors, indent=2)
        )

        raise RuntimeError(json.dumps(errors))

    return {
        "statusCode": 200,
        "files_processed": sum(
            item["status"] == "success"
            for item in processed
        ),
        "processed": processed
    }
