import sys

from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job

from pyspark.context import SparkContext
from pyspark.sql import functions as F
from pyspark.sql.window import Window


# ============================================================
# JOB SETUP
# ============================================================

args = getResolvedOptions(sys.argv, [
    "JOB_NAME",
    "silver_database",
    "gold_bucket",
    "gold_database"
])

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

job = Job(glueContext)
job.init(args["JOB_NAME"], args)

logger = glueContext.get_logger()

spark.conf.set("spark.sql.session.timeZone", "UTC")
spark.conf.set("spark.sql.ansi.enabled", "false")

SILVER_DB = args["silver_database"]
GOLD_BUCKET = args["gold_bucket"]
GOLD_DB = args["gold_database"]

GOLD_PATH = f"s3://{GOLD_BUCKET}/youtube/"

spark.sql(f"CREATE DATABASE IF NOT EXISTS {GOLD_DB}")


# ============================================================
# STEP 1: READ ALL FOUR SILVER TABLES
# ============================================================

def read_table(table_name):

    logger.info(
        f"Reading {SILVER_DB}.{table_name}"
    )

    return spark.table(
        f"{SILVER_DB}.{table_name}"
    )


historical_stats = read_table(
    "clean_video_statistics"
)

historical_ref = read_table(
    "clean_reference_data"
)

live_stats = read_table(
    "live_video_statistics"
)

live_ref = read_table(
    "live_reference_data"
)


# ============================================================
# STEP 2: STANDARDIZE HISTORICAL DATA
# ============================================================

historical = historical_stats.select(

    F.col("video_id").cast("string"),
    F.col("title").cast("string"),
    F.col("channel_title").cast("string"),

    F.lit(None).cast("string").alias("channel_id"),

    F.col("category_id").cast("long"),
    F.col("region").cast("string"),

    F.to_date("date").alias("trending_date"),

    F.col("views").cast("long"),
    F.col("likes").cast("long"),
    F.col("dislikes").cast("long"),
    F.col("comment_count").cast("long"),

    F.to_timestamp("date").alias("snapshot_at"),

    F.lit("historical").alias("data_source")
)

logger.info("Historical statistics standardized")


# ============================================================
# STEP 3: STANDARDIZE LIVE API DATA
# ============================================================

live = live_stats.select(

    F.col("video_id").cast("string"),
    F.col("title").cast("string"),
    F.col("channel_title").cast("string"),
    F.col("channel_id").cast("string"),

    F.col("category_id").cast("long"),
    F.col("region").cast("string"),

    F.to_date("date").alias("trending_date"),

    F.col("view_count").cast("long").alias("views"),
    F.col("like_count").cast("long").alias("likes"),

    # Public dislike counts unavailable in live API
    F.lit(None).cast("long").alias("dislikes"),

    F.col("comment_count").cast("long"),

    F.to_timestamp(
        "_ingestion_timestamp"
    ).alias("snapshot_at"),

    F.lit("live_api").alias("data_source")
)

logger.info("Live statistics standardized")


# ============================================================
# STEP 4: BUILD CATEGORY LOOKUPS
# ============================================================

historical_lookup = (

    historical_ref.select(

        F.col("category_id").cast("long"),
        F.col("region").cast("string"),

        F.col("category_title").alias(
            "category_name"
        ),

        F.lit("historical").alias("data_source")
    )

    .groupBy(
        "category_id",
        "region",
        "data_source"
    )

    .agg(
        F.min("category_name").alias(
            "category_name"
        )
    )
)


# Select latest live category metadata
reference_window = Window.partitionBy(
    "category_id",
    "region"
).orderBy(

    F.col("reference_timestamp").desc_nulls_last(),
    F.col("category_name").asc()
)


live_lookup = (

    live_ref.select(

        F.col("category_id").cast("long"),
        F.col("region").cast("string"),

        F.col("category_title").alias(
            "category_name"
        ),

        F.to_timestamp(
            "_ingestion_timestamp"
        ).alias("reference_timestamp")
    )

    .withColumn(
        "_rn",
        F.row_number().over(reference_window)
    )

    .filter(F.col("_rn") == 1)

    .drop("_rn", "reference_timestamp")

    .withColumn(
        "data_source",
        F.lit("live_api")
    )
)


category_lookup = historical_lookup.unionByName(
    live_lookup
)


# ============================================================
# STEP 5: COMBINE HISTORICAL AND LIVE DATA
# ============================================================

stats = historical.unionByName(live)

stats = stats.filter(

    F.col("video_id").isNotNull()
    & F.col("trending_date").isNotNull()
    & F.col("snapshot_at").isNotNull()
    & F.col("region").isNotNull()
)


stats = stats.join(

    F.broadcast(category_lookup),

    on=[
        "category_id",
        "region",
        "data_source"
    ],

    how="left"
)

stats = stats.fillna(
    {"category_name": "Unknown"}
)

stats = stats.withColumn(

    "channel_key",

    F.when(
        F.col("channel_id").isNotNull(),
        F.concat(
            F.lit("id:"),
            F.col("channel_id")
        )
    ).otherwise(

        F.concat(
            F.lit("title:"),
            F.coalesce(
                F.col("channel_title"),
                F.lit("Unknown")
            )
        )
    )
)


# ============================================================
# STEP 6: DAILY SNAPSHOT DEDUPLICATION
# ============================================================

# Keep the latest observation of each video
# per region, date and data source.

daily_window = Window.partitionBy(

    "video_id",
    "region",
    "trending_date",
    "data_source"

).orderBy(

    F.col("snapshot_at").desc(),
    F.col("views").desc_nulls_last(),
    F.col("likes").desc_nulls_last(),
    F.col("comment_count").desc_nulls_last(),
    F.col("title").asc_nulls_last()
)


daily_stats = (

    stats.withColumn(
        "_rn",
        F.row_number().over(daily_window)
    )

    .filter(F.col("_rn") == 1)

    .drop("_rn")
)


# Consistent engagement definition for both sources.
# Dislikes excluded because live API does not provide them.

daily_stats = daily_stats.withColumn(

    "like_ratio",

    F.when(

        F.col("views") > 0,

        F.round(
            F.col("likes") / F.col("views") * 100,
            4
        )
    )
)


daily_stats = daily_stats.withColumn(

    "engagement_rate",

    F.when(

        F.col("views") > 0,

        F.round(

            (
                F.col("likes")
                + F.col("comment_count")
            ) / F.col("views") * 100,

            4
        )
    )
)


daily_stats = daily_stats.cache()

daily_count = daily_stats.count()

logger.info(
    f"Combined daily observations: {daily_count}"
)

if daily_count == 0:
    raise ValueError("No Silver data available")


# ============================================================
# GOLD TABLE 1: TRENDING ANALYTICS
# ============================================================

logger.info("Building trending_analytics")


trending = daily_stats.groupBy(

    "region",
    "trending_date",
    "data_source"

).agg(

    F.countDistinct("video_id").alias(
        "total_videos"
    ),

    F.sum("views").alias("total_views"),

    F.sum("likes").alias("total_likes"),

    F.sum("dislikes").alias("total_dislikes"),

    F.sum("comment_count").alias(
        "total_comments"
    ),

    F.round(
        F.avg("views"), 2
    ).alias("avg_views_per_video"),

    F.round(
        F.avg("like_ratio"), 4
    ).alias("avg_like_ratio"),

    F.round(
        F.avg("engagement_rate"), 4
    ).alias("avg_engagement_rate"),

    F.max("views").alias("max_views"),

    F.countDistinct("channel_key").alias(
        "unique_channels"
    ),

    F.countDistinct("category_id").alias(
        "unique_categories"
    )
)


# ============================================================
# GOLD TABLE 2: CHANNEL ANALYTICS
# ============================================================

logger.info("Building channel_analytics")


# Count trending appearances separately.
channel_history = daily_stats.groupBy(

    "channel_key",
    "region",
    "data_source"

).agg(

    F.count("*").alias("times_trending"),

    F.countDistinct("trending_date").alias(
        "days_trending"
    ),

    F.min("trending_date").alias(
        "first_trending"
    ),

    F.max("trending_date").alias(
        "last_trending"
    ),

    F.sort_array(
        F.collect_set("category_name")
    ).alias("categories")
)


# Keep latest observation per video per region/source.
# Prevents summing cumulative views across multiple days.

latest_window = Window.partitionBy(

    "video_id",
    "region",
    "data_source"

).orderBy(

    F.col("snapshot_at").desc(),
    F.col("views").desc_nulls_last()
)


latest_videos = (

    daily_stats.withColumn(

        "_rn",

        F.row_number().over(latest_window)
    )

    .filter(F.col("_rn") == 1)

    .drop("_rn")
)


channel = latest_videos.groupBy(

    "channel_key",
    "region",
    "data_source"

).agg(

    F.max("channel_title").alias(
        "channel_title"
    ),

    F.max("channel_id").alias(
        "channel_id"
    ),

    F.countDistinct("video_id").alias(
        "total_videos"
    ),

    F.sum("views").alias("total_views"),

    F.sum("likes").alias("total_likes"),

    F.sum("comment_count").alias(
        "total_comments"
    ),

    F.round(
        F.avg("views"), 2
    ).alias("avg_views_per_video"),

    F.round(
        F.avg("engagement_rate"), 4
    ).alias("avg_engagement_rate"),

    F.max("views").alias("peak_views")
)


channel = channel.join(

    channel_history,

    on=[
        "channel_key",
        "region",
        "data_source"
    ],

    how="left"
)


# Rank channels separately for each region and source.
rank_window = Window.partitionBy(

    "region",
    "data_source"

).orderBy(

    F.col("total_views").desc_nulls_last()
)


channel = channel.withColumn(

    "rank_in_region",

    F.dense_rank().over(rank_window)
)


# ============================================================
# GOLD TABLE 3: CATEGORY ANALYTICS
# ============================================================

logger.info("Building category_analytics")


category = daily_stats.groupBy(

    "category_id",
    "category_name",
    "region",
    "trending_date",
    "data_source"

).agg(

    F.countDistinct("video_id").alias(
        "video_count"
    ),

    F.sum("views").alias("total_views"),

    F.sum("likes").alias("total_likes"),

    F.sum("comment_count").alias(
        "total_comments"
    ),

    F.round(
        F.avg("views"), 2
    ).alias("avg_views_per_video"),

    F.round(
        F.avg("engagement_rate"), 4
    ).alias("avg_engagement_rate"),

    F.countDistinct("channel_key").alias(
        "unique_channels"
    )
)


share_window = Window.partitionBy(

    "region",
    "trending_date",
    "data_source"
)


category = category.withColumn(

    "regional_total_views",

    F.sum("total_views").over(share_window)
)


category = category.withColumn(

    "view_share_pct",

    F.when(

        F.col("regional_total_views") > 0,

        F.round(

            F.col("total_views")
            / F.col("regional_total_views")
            * 100,

            4
        )
    )
)


# ============================================================
# STEP 7: WRITE GOLD PARQUET AND REGISTER TABLES
# ============================================================

def write_gold(df, table_name):

    path = f"{GOLD_PATH}{table_name}/"

    partitions = [
        "region",
        "data_source"
    ]

    df = df.withColumn(

        "_aggregated_at",

        F.current_timestamp()
    )

    df = df.cache()

    row_count = df.count()

    if row_count == 0:

        df.unpersist()

        raise ValueError(
            f"No records for {table_name}"
        )

    logger.info(
        f"Writing {row_count} rows to {path}"
    )

    # Full refresh prevents duplicate Gold aggregations.

    (

        df.repartition(*partitions)

        .write

        .mode("overwrite")

        .option("compression", "snappy")

        .partitionBy(*partitions)

        .parquet(path)
    )


    # Generate Glue table schema automatically.

    columns = ",\n".join(

        f"`{field.name}` {field.dataType.simpleString()}"

        for field in df.schema.fields

        if field.name not in partitions
    )


    spark.sql(f"""

        CREATE EXTERNAL TABLE IF NOT EXISTS

        {GOLD_DB}.{table_name} (

            {columns}

        )

        PARTITIONED BY (

            region STRING,

            data_source STRING

        )

        STORED AS PARQUET

        LOCATION '{path}'

    """)


    spark.sql(f"""

        MSCK REPAIR TABLE

        {GOLD_DB}.{table_name}

        SYNC PARTITIONS

    """)


    logger.info(

        f"Gold table completed: "
        f"{GOLD_DB}.{table_name} | "
        f"Rows: {row_count}"
    )

    df.unpersist()

    return row_count


# ============================================================
# STEP 8: EXECUTE GOLD WRITES
# ============================================================

trending_count = write_gold(

    trending,

    "trending_analytics"
)


channel_count = write_gold(

    channel,

    "channel_analytics"
)


category_count = write_gold(

    category,

    "category_analytics"
)


# ============================================================
# STEP 9: FINAL SUMMARY
# ============================================================

logger.info("========== GOLD ETL SUMMARY ==========")

logger.info(
    f"Silver daily observations: {daily_count}"
)

logger.info(
    f"Trending analytics rows: {trending_count}"
)

logger.info(
    f"Channel analytics rows: {channel_count}"
)

logger.info(
    f"Category analytics rows: {category_count}"
)

logger.info(f"Gold database: {GOLD_DB}")

logger.info(f"Gold S3 path: {GOLD_PATH}")

logger.info("Gold layer build complete")

daily_stats.unpersist()

job.commit()