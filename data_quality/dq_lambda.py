import os
import json
import logging

import boto3
import awswrangler as wr

# Logging
logger = logging.getLogger()
logger.setLevel(logging.INFO)

# AWS clients
sns = boto3.client("sns")
glue = boto3.client("glue")

# Configuration
DATABASE = os.environ.get(
    "GLUE_DB_SILVER",
    "yt_pipeline_silver_dev"
)

ATHENA_OUTPUT = os.environ["ATHENA_OUTPUT_LOCATION"]

WORKGROUP = os.environ.get(
    "ATHENA_WORKGROUP",
    "primary"
)

SNS_TOPIC = os.environ.get(
    "SNS_ALERT_TOPIC_ARN", ""
)

MIN_ROWS = int(
    os.environ.get("DQ_MIN_ROW_COUNT", "10")
)

MAX_NULL_PCT = float(
    os.environ.get("DQ_MAX_NULL_PERCENT", "5.0")
)

FRESHNESS_HOURS = int(
    os.environ.get("DQ_FRESHNESS_HOURS", "48")
)

MAX_VIEWS = 50_000_000_000

REGIONS = {
    "ca", "de", "fr", "gb", "in",
    "jp", "kr", "mx", "ru", "us"
}


# Table-specific quality rules
TABLE_CONFIG = {

    "clean_video_statistics": {
        "critical": [
            "video_id",
            "title",
            "channel_title",
            "category_id",
            "views",
            "region",
            "date"
        ],
        "numeric": [
            "views",
            "likes",
            "dislikes",
            "comment_count"
        ],
        "grain": [
            "video_id",
            "region",
            "date"
        ],
        "freshness": False,
        "view_column": "views"
    },

    "clean_reference_data": {
        "critical": [
            "category_id",
            "category_title",
            "region"
        ],
        "numeric": ["category_id"],
        "grain": [
            "category_id",
            "region"
        ],
        "freshness": False,
        "view_column": None
    },

    "live_video_statistics": {
        "critical": [
            "video_id",
            "title",
            "channel_title",
            "category_id",
            "view_count",
            "region",
            "date",
            "hour",
            "ingestion_id",
            "_ingestion_timestamp"
        ],
        "numeric": [
            "view_count",
            "like_count",
            "comment_count"
        ],
        "grain": [
            "video_id",
            "region",
            "date",
            "hour",
            "ingestion_id"
        ],
        "freshness": True,
        "view_column": "view_count"
    },

    "live_reference_data": {
        "critical": [
            "category_id",
            "category_title",
            "region",
            "date",
            "hour",
            "ingestion_id",
            "_ingestion_timestamp"
        ],
        "numeric": ["category_id"],
        "grain": [
            "category_id",
            "region",
            "date",
            "hour",
            "ingestion_id"
        ],
        "freshness": True,
        "view_column": None
    }
}


# Execute Athena SQL
def run_query(query):

    logger.info(f"Executing SQL: {query}")

    return wr.athena.read_sql_query(
        sql=query,
        database=DATABASE,
        workgroup=WORKGROUP,
        s3_output=ATHENA_OUTPUT,
        ctas_approach=False,
        keep_files=True
    )


# Standard quality result
def result(table, check, passed, **details):

    output = {
        "table": table,
        "check": check,
        "passed": bool(passed),
        **details
    }

    logger.info(json.dumps(output, default=str))

    return output


# 1. Schema validation
def check_schema(table, config):

    metadata = glue.get_table(
        DatabaseName=DATABASE,
        Name=table
    )["Table"]

    actual_columns = {
        col["Name"]
        for col in (
            metadata["StorageDescriptor"]["Columns"]
            + metadata.get("PartitionKeys", [])
        )
    }

    expected_columns = set(
        config["critical"]
        + config["numeric"]
        + config["grain"]
    )

    missing = sorted(
        expected_columns - actual_columns
    )

    return result(
        table,
        "schema",
        len(missing) == 0,
        missing_columns=missing
    )


# 2. Row count, nulls and numeric ranges
def check_statistics(table, config):

    checks = []

    expressions = ["COUNT(*) AS total_rows"]

    for col in config["critical"]:

        expressions.append(
            f"""
            COUNT_IF(
                "{col}" IS NULL
                OR TRIM(CAST("{col}" AS VARCHAR)) = ''
            ) AS "null_{col}"
            """
        )

    for col in config["numeric"]:

        condition = (
            f'"{col}" <= 0'
            if col == "category_id"
            else f'"{col}" < 0'
        )

        expressions.append(
            f"""
            COUNT_IF({condition})
            AS "invalid_{col}"
            """
        )

    view_col = config["view_column"]

    if view_col:

        expressions.append(
            f"""
            COUNT_IF("{view_col}" > {MAX_VIEWS})
            AS extreme_views
            """
        )

    query = f"""
        SELECT {", ".join(expressions)}
        FROM "{table}"
    """

    row = run_query(query).iloc[0]

    total = int(row["total_rows"])

    checks.append(
        result(
            table,
            "row_count",
            total >= MIN_ROWS,
            value=total,
            threshold=MIN_ROWS
        )
    )

    if total == 0:
        return checks

    for col in config["critical"]:

        count = int(row[f"null_{col}"])

        percentage = count / total * 100

        checks.append(
            result(
                table,
                "null_percentage",
                percentage <= MAX_NULL_PCT,
                column=col,
                null_count=count,
                percentage=round(percentage, 4),
                threshold=MAX_NULL_PCT
            )
        )

    for col in config["numeric"]:

        count = int(row[f"invalid_{col}"])

        checks.append(
            result(
                table,
                "value_range",
                count == 0,
                column=col,
                invalid_count=count
            )
        )

    if view_col:

        extreme = int(row["extreme_views"])

        checks.append(
            result(
                table,
                "extreme_views",
                extreme == 0,
                invalid_count=extreme,
                threshold=MAX_VIEWS
            )
        )

    return checks


# 3. Regional coverage
def check_regions(table):

    df = run_query(f"""
        SELECT region, COUNT(*) AS total_rows
        FROM "{table}"
        GROUP BY region
    """)

    actual = {
        str(region)
        for region in df["region"].dropna()
    }

    missing = sorted(REGIONS - actual)
    unexpected = sorted(actual - REGIONS)

    null_regions = bool(df["region"].isna().any())

    return result(
        table,
        "region_coverage",
        not missing and not unexpected and not null_regions,
        expected_regions=len(REGIONS),
        actual_regions=len(actual),
        missing_regions=missing,
        unexpected_regions=unexpected,
        null_regions=null_regions
    )


# 4. Duplicate validation
def check_duplicates(table, config):

    grain = ", ".join(
        f'"{col}"'
        for col in config["grain"]
    )

    df = run_query(f"""
        SELECT COALESCE(
            SUM(record_count - 1), 0
        ) AS duplicate_count
        FROM (
            SELECT
                {grain},
                COUNT(*) AS record_count
            FROM "{table}"
            GROUP BY {grain}
            HAVING COUNT(*) > 1
        )
    """)

    duplicates = int(
        df.iloc[0]["duplicate_count"]
    )

    return result(
        table,
        "duplicates",
        duplicates == 0,
        duplicate_count=duplicates,
        grain=config["grain"]
    )


# 5. Data freshness
def check_freshness(table, config):

    if not config["freshness"]:

        return result(
            table,
            "freshness",
            True,
            skipped=True,
            reason="Historical static dataset"
        )

    df = run_query(f"""
        SELECT
            region,
            CAST(
                MAX(
                    TRY(
                        FROM_ISO8601_TIMESTAMP(
                            CAST(
                                _ingestion_timestamp
                                AS VARCHAR
                            )
                        )
                    )
                ) AS VARCHAR
            ) AS latest_ingestion,

            COUNT_IF(
                TRY(
                    FROM_ISO8601_TIMESTAMP(
                        CAST(
                            _ingestion_timestamp
                            AS VARCHAR
                        )
                    )
                ) BETWEEN
                    CURRENT_TIMESTAMP
                    - INTERVAL '{FRESHNESS_HOURS}' HOUR
                    AND CURRENT_TIMESTAMP
            ) AS fresh_rows

        FROM "{table}"
        GROUP BY region
    """)

    fresh_regions = {
        str(row["region"])
        for _, row in df.iterrows()
        if int(row["fresh_rows"]) > 0
    }

    stale_regions = sorted(
        REGIONS - fresh_regions
    )

    return result(
        table,
        "freshness",
        len(stale_regions) == 0,
        threshold_hours=FRESHNESS_HOURS,
        fresh_regions=sorted(fresh_regions),
        stale_regions=stale_regions
    )


# SNS alert
def send_alert(failed_checks):

    if not SNS_TOPIC:
        return

    try:

        sns.publish(
            TopicArn=SNS_TOPIC,
            Subject="[YT Pipeline] Data quality FAILED",
            Message=json.dumps(
                failed_checks,
                indent=2,
                default=str
            )
        )

    except Exception:

        logger.exception(
            "Failed to publish SNS alert"
        )


# Main Lambda handler
def lambda_handler(event, context):

    tables = event.get(
        "tables",
        list(TABLE_CONFIG.keys())
    )

    if not isinstance(tables, list) or not tables:
        raise ValueError("No valid tables supplied")

    all_results = []

    for table in tables:

        if table not in TABLE_CONFIG:

            all_results.append(
                result(
                    table,
                    "table_validation",
                    False,
                    message="Unsupported table"
                )
            )

            continue

        config = TABLE_CONFIG[table]

        logger.info(
            f"Validating {DATABASE}.{table}"
        )

        try:

            schema_result = check_schema(
                table,
                config
            )

            all_results.append(schema_result)

            if not schema_result["passed"]:
                continue

            all_results.extend(
                check_statistics(table, config)
            )

            all_results.append(
                check_regions(table)
            )

            all_results.append(
                check_duplicates(table, config)
            )

            all_results.append(
                check_freshness(table, config)
            )

        except Exception as e:

            logger.exception(
                f"Quality check failed: {table}"
            )

            all_results.append(
                result(
                    table,
                    "execution_error",
                    False,
                    message=str(e)
                )
            )

    failed = [
        item
        for item in all_results
        if not item["passed"]
    ]

    skipped = [
        item
        for item in all_results
        if item.get("skipped", False)
    ]

    passed_count = sum(
        item["passed"]
        and not item.get("skipped", False)
        for item in all_results
    )

    quality_passed = len(failed) == 0

    if failed:
        send_alert(failed)

    summary = {
        "quality_passed": quality_passed,
        "database": DATABASE,
        "tables_checked": len(tables),
        "checks_total": len(all_results),
        "checks_passed": passed_count,
        "checks_failed": len(failed),
        "checks_skipped": len(skipped),
        "failed_checks": failed,
        "details": all_results
    }

    logger.info(
        json.dumps(summary, default=str)
    )

    return summary