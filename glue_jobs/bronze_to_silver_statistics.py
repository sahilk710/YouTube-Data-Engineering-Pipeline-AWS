"""
AWS Glue ETL: Historical Bronze Statistics -> Silver

- Reads historical YouTube CSV data
- Enforces schema
- Cleans and validates records
- Deduplicates video snapshots
- Calculates engagement metrics
- Writes partitioned Snappy Parquet
- Registers Silver table in Glue Data Catalog
"""

import sys

from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.dynamicframe import DynamicFrame

from pyspark.context import SparkContext
from pyspark.sql import functions as F
from pyspark.sql.window import Window


# Job configuration
args = getResolvedOptions(sys.argv, [
    "JOB_NAME"
])

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

job = Job(glueContext)
job.init(args["JOB_NAME"], args)

logger = glueContext.get_logger()

spark.conf.set("spark.sql.session.timeZone", "UTC")
spark.conf.set("spark.sql.ansi.enabled", "false")


# S3 and Glue configuration
BRONZE_BUCKET = "yt-data-pipeline-bronze-dev-sahil"
SILVER_BUCKET = "yt-data-pipeline-silver-dev-sahil"

BRONZE_PATH = (
    f"s3://{BRONZE_BUCKET}/youtube/raw_statistics/"
)

SILVER_PATH = (
    f"s3://{SILVER_BUCKET}/youtube/statistics/"
)

QUARANTINE_PATH = (
    f"s3://{SILVER_BUCKET}/youtube/quarantine/statistics/"
)

SILVER_DB = "yt_pipeline_silver_dev"
SILVER_TABLE = "clean_video_statistics"

REGIONS = [
    "ca", "de", "fr", "gb", "in",
    "jp", "kr", "mx", "ru", "us"
]


# Step 1: Read historical Bronze CSV files
logger.info(f"Reading Bronze data: {BRONZE_PATH}")

df = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "false")
    .option("multiLine", "true")
    .option("quote", '"')
    .option("escape", '"')
    .option("mode", "PERMISSIVE")
    .option("recursiveFileLookup", "true")
    .option("pathGlobFilter", "*.csv")
    .csv(BRONZE_PATH)
)

df = df.withColumn(
    "_source_file",
    F.input_file_name()
)

df = df.withColumn(
    "region",
    F.lower(
        F.regexp_extract(
            F.col("_source_file"),
            r"region=([^/]+)",
            1
        )
    )
)

initial_count = df.count()

logger.info(f"Bronze records: {initial_count}")

if initial_count == 0:
    raise ValueError("No Bronze CSV records found")


# Step 2: Schema enforcement
column_types = {
    "video_id": "string",
    "trending_date": "string",
    "title": "string",
    "channel_title": "string",
    "category_id": "long",
    "publish_time": "string",
    "tags": "string",
    "views": "long",
    "likes": "long",
    "dislikes": "long",
    "comment_count": "long",
    "thumbnail_link": "string",
    "comments_disabled": "boolean",
    "ratings_disabled": "boolean",
    "video_error_or_removed": "boolean",
    "description": "string"
}

required_columns = [
    "video_id",
    "trending_date",
    "title",
    "category_id",
    "views"
]

missing = set(required_columns) - set(df.columns)

if missing:
    raise ValueError(
        f"Missing required columns: {missing}"
    )

for name, data_type in column_types.items():

    if name not in df.columns:
        df = df.withColumn(
            name,
            F.lit(None).cast(data_type)
        )

    else:
        df = df.withColumn(
            name,
            F.col(name).cast(data_type)
        )

df = df.select(
    *column_types.keys(),
    "region",
    "_source_file"
)


# Step 3: Clean and standardize
df = df.withColumn(
    "video_id",
    F.trim(F.col("video_id"))
)

df = df.withColumn(
    "title",
    F.trim(F.col("title"))
)

df = df.withColumn(
    "channel_title",
    F.trim(F.col("channel_title"))
)

# Kaggle trending date format: YY.DD.MM
df = df.withColumn(
    "date",
    F.when(
        F.col("trending_date").rlike(
            r"^\d{2}\.\d{2}\.\d{2}$"
        ),
        F.to_date(
            F.col("trending_date"),
            "yy.dd.MM"
        )
    ).otherwise(
        F.to_date(F.col("trending_date"))
    )
)

df = df.withColumn(
    "published_at",
    F.to_timestamp(F.col("publish_time"))
)

df = df.withColumn(
    "_data_source",
    F.lit("kaggle_historical")
)

df = df.withColumn(
    "_processed_at",
    F.current_timestamp()
)

df = df.withColumn(
    "_job_name",
    F.lit(args["JOB_NAME"])
)


# Step 4: Data quality validation
df = df.withColumn(
    "_dq_error",
    F.concat_ws(
        "; ",
        F.when(
            F.col("video_id").isNull()
            | (F.col("video_id") == ""),
            F.lit("Invalid video ID")
        ),
        F.when(
            F.col("title").isNull()
            | (F.col("title") == ""),
            F.lit("Missing title")
        ),
        F.when(
            F.col("date").isNull(),
            F.lit("Invalid trending date")
        ),
        F.when(
            ~F.col("region").isin(REGIONS),
            F.lit("Invalid region")
        ),
        F.when(
            F.col("category_id").isNull()
            | (F.col("category_id") <= 0),
            F.lit("Invalid category ID")
        ),
        F.when(
            F.col("views").isNull()
            | (F.col("views") < 0),
            F.lit("Invalid views")
        ),
        F.when(
            F.col("likes") < 0,
            F.lit("Negative likes")
        ),
        F.when(
            F.col("dislikes") < 0,
            F.lit("Negative dislikes")
        ),
        F.when(
            F.col("comment_count") < 0,
            F.lit("Negative comment count")
        )
    )
)

invalid_df = df.filter(
    F.col("_dq_error") != ""
)

valid_df = df.filter(
    F.col("_dq_error") == ""
).drop("_dq_error")

invalid_count = invalid_df.count()
valid_count = valid_df.count()

logger.info(f"Valid records: {valid_count}")
logger.info(f"Invalid records: {invalid_count}")


# Write rejected records to quarantine
if invalid_count > 0:

    (
        invalid_df.write
        .mode("overwrite")
        .option("compression", "snappy")
        .parquet(QUARANTINE_PATH)
    )

if valid_count == 0:
    raise ValueError("No valid records found")


# Step 5: Deduplication
# Grain: one video per region per trending date

payload_columns = sorted(valid_df.columns)

valid_df = valid_df.withColumn(
    "_row_hash",
    F.sha2(
        F.to_json(
            F.struct(*payload_columns)
        ),
        256
    )
)

window = Window.partitionBy(
    "video_id",
    "region",
    "date"
).orderBy(
    F.col("views").desc_nulls_last(),
    F.col("likes").desc_nulls_last(),
    F.col("comment_count").desc_nulls_last(),
    F.col("_row_hash").asc()
)

df = (
    valid_df
    .withColumn(
        "_row_number",
        F.row_number().over(window)
    )
    .filter(F.col("_row_number") == 1)
    .drop("_row_number", "_row_hash")
)

clean_count = df.count()

duplicates_removed = valid_count - clean_count

logger.info(
    f"Duplicates removed: {duplicates_removed}"
)


# Step 6: Derived analytical metrics
df = df.withColumn(
    "like_ratio",
    F.when(
        F.col("views") > 0,
        F.round(
            F.col("likes") / F.col("views") * 100,
            4
        )
    )
)

df = df.withColumn(
    "engagement_rate",
    F.when(
        F.col("views") > 0,
        F.round(
            (
                F.col("likes")
                + F.col("dislikes")
                + F.col("comment_count")
            ) / F.col("views") * 100,
            4
        )
    )
)

df = df.withColumn(
    "comment_ratio",
    F.when(
        F.col("views") > 0,
        F.round(
            F.col("comment_count")
            / F.col("views") * 100,
            4
        )
    )
)

df = df.drop(
    "trending_date",
    "publish_time"
)

df = df.withColumn(
    "date",
    F.date_format("date", "yyyy-MM-dd")
)


# Step 7: Write partitioned Silver Parquet
logger.info(f"Writing Silver data: {SILVER_PATH}")

(
    df.write
    .mode("overwrite")
    .option("compression", "snappy")
    .partitionBy("region", "date")
    .parquet(SILVER_PATH)
)


# Step 8: Register Glue Catalog table
# Requires Glue Data Catalog as Spark Hive metastore

spark.sql(f"""
    CREATE DATABASE IF NOT EXISTS {SILVER_DB}
""")

spark.sql(f"""
    CREATE EXTERNAL TABLE IF NOT EXISTS
    {SILVER_DB}.{SILVER_TABLE} (
        video_id STRING,
        title STRING,
        channel_title STRING,
        category_id BIGINT,
        tags STRING,
        views BIGINT,
        likes BIGINT,
        dislikes BIGINT,
        comment_count BIGINT,
        thumbnail_link STRING,
        comments_disabled BOOLEAN,
        ratings_disabled BOOLEAN,
        video_error_or_removed BOOLEAN,
        description STRING,
        _source_file STRING,
        published_at TIMESTAMP,
        _data_source STRING,
        _processed_at TIMESTAMP,
        _job_name STRING,
        like_ratio DOUBLE,
        engagement_rate DOUBLE,
        comment_ratio DOUBLE
    )
    PARTITIONED BY (
        region STRING,
        date STRING
    )
    STORED AS PARQUET
    LOCATION '{SILVER_PATH}'
""")

spark.sql(f"""
    MSCK REPAIR TABLE
    {SILVER_DB}.{SILVER_TABLE}
""")


# Step 9: Execution summary
logger.info("========== ETL SUMMARY ==========")
logger.info(f"Bronze records: {initial_count}")
logger.info(f"Rejected records: {invalid_count}")
logger.info(f"Duplicates removed: {duplicates_removed}")
logger.info(f"Silver records: {clean_count}")
logger.info(f"Silver path: {SILVER_PATH}")
logger.info(f"Glue table: {SILVER_DB}.{SILVER_TABLE}")
logger.info("=================================")

job.commit()