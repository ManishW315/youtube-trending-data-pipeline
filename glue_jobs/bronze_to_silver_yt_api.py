"""
Glue Job: Bronze -> Silver (YouTube Data API v3)

Inputs:
  - API statistics table: raw YouTube videos.list JSON response documents
  - API reference table: raw YouTube videoCategories.list JSON response documents

Outputs:
  - Silver Parquet video statistics
  - Silver Parquet category reference data

Example Glue job parameters:
  --JOB_NAME bronze-to-silver-api
  --bronze_database yt_data_pipeline_bronze_dev
  --bronze_statistics_table bronze_api_raw_statistics
  --bronze_reference_table bronze_api_raw_statistics_reference_data
  --silver_bucket yt-trending-de-silver-ap-south-1-dev
  --silver_database yt_data_pipeline_silver_dev
  --silver_statistics_table silver_api_raw_statistics
  --silver_reference_table silver_api_raw_statistics_reference_data

Important:
  This script expects the crawler to expose the JSON "items" property as an
  array/struct column. Inspect the actual Glue table schema if it does not.
"""

import sys

from awsglue.context import GlueContext
from awsglue.dynamicframe import DynamicFrame
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import functions as F
from pyspark.sql.window import Window


REQUIRED_ARGS = [
    "JOB_NAME",
    "bronze_database",
    "bronze_statistics_table",
    "bronze_reference_table",
    "silver_bucket",
    "silver_database",
    "silver_statistics_table",
    "silver_reference_table",
]

args = getResolvedOptions(sys.argv, REQUIRED_ARGS)

sc = SparkContext.getOrCreate()
glue_context = GlueContext(sc)
spark = glue_context.spark_session
job = Job(glue_context)
job.init(args["JOB_NAME"], args)
logger = glue_context.get_logger()

BRONZE_DB = args["bronze_database"]
BRONZE_STATS_TABLE = args["bronze_statistics_table"]
BRONZE_REFERENCE_TABLE = args["bronze_reference_table"]

SILVER_BUCKET = args["silver_bucket"]
SILVER_DB = args["silver_database"]
SILVER_STATS_TABLE = args["silver_statistics_table"]
SILVER_REFERENCE_TABLE = args["silver_reference_table"]

SILVER_STATS_PATH = f"s3://{SILVER_BUCKET}/youtube/api/statistics/"
SILVER_REFERENCE_PATH = f"s3://{SILVER_BUCKET}/youtube/api/reference_data/"


def read_catalog_table(database, table):
    logger.info(f"Reading Glue Catalog table: {database}.{table}")
    dyf = glue_context.create_dynamic_frame.from_catalog(
        database=database,
        table_name=table,
        transformation_ctx=f"read_{table}",
    )
    return dyf.toDF()


def optional_nested_col(df, path, data_type="string"):
    """Return a nested field if available; otherwise return a typed NULL."""
    try:
        return F.col(path)
    except Exception:
        return F.lit(None).cast(data_type)


def resolve_region(df, metadata_col="item_metadata"):
    if "region" in df.columns:
        return F.lower(F.trim(F.col("region").cast("string")))
    if "partition_0" in df.columns:
        return F.lower(F.trim(F.col("partition_0").cast("string")))
    return F.lit("unknown")


def write_catalog_parquet(df, path, table_name, partition_cols=None):
    dyf = DynamicFrame.fromDF(df, glue_context, f"dyf_{table_name}")
    sink = glue_context.getSink(
        connection_type="s3",
        path=path,
        enableUpdateCatalog=True,
        updateBehavior="UPDATE_IN_DATABASE",
        partitionKeys=partition_cols or [],
        transformation_ctx=f"sink_{table_name}",
    )
    sink.setCatalogInfo(catalogDatabase=SILVER_DB, catalogTableName=table_name)
    sink.setFormat("glueparquet", compression="snappy")
    sink.writeFrame(dyf)
    logger.info(f"Wrote {table_name} to {path}")


# ---------------------------------------------------------------------------
# 1. API statistics: nested JSON documents -> one row per video
# ---------------------------------------------------------------------------
raw_stats = read_catalog_table(BRONZE_DB, BRONZE_STATS_TABLE)

if "items" not in raw_stats.columns:
    raise ValueError(
        "The API statistics Catalog table has no 'items' column. "
        "Inspect the Glue table schema and confirm the crawler classified "
        "the JSON response as a structured document."
    )

stats = raw_stats.withColumn("item", F.explode_outer(F.col("items")))

# The Lambda writes _pipeline_metadata into each JSON document. Depending on
# crawler inference, it should appear as a struct column. If it is absent,
# region may still be available as a partition column.
if "_pipeline_metadata" in stats.columns:
    metadata_region = F.col("_pipeline_metadata.region").cast("string")
    ingestion_timestamp = F.col("_pipeline_metadata.ingestion_timestamp").cast("string")
else:
    metadata_region = F.lit(None).cast("string")
    ingestion_timestamp = F.lit(None).cast("string")

if "region" in stats.columns:
    partition_region = F.col("region").cast("string")
elif "partition_0" in stats.columns:
    partition_region = F.col("partition_0").cast("string")
else:
    partition_region = F.lit(None).cast("string")

stats = stats.select(
    F.col("item.id").cast("string").alias("video_id"),
    F.col("item.snippet.title").cast("string").alias("title"),
    F.col("item.snippet.channelId").cast("string").alias("channel_id"),
    F.col("item.snippet.channelTitle").cast("string").alias("channel_title"),
    F.col("item.snippet.categoryId").cast("int").alias("category_id"),
    F.col("item.snippet.publishedAt").cast("timestamp").alias("published_at"),
    F.col("item.snippet.description").cast("string").alias("description"),
    F.col("item.statistics.viewCount").cast("long").alias("views"),
    F.col("item.statistics.likeCount").cast("long").alias("likes"),
    F.col("item.statistics.commentCount").cast("long").alias("comment_count"),
    F.col("item.contentDetails.duration").cast("string").alias("duration"),
    F.lower(
        F.trim(
            F.coalesce(metadata_region, partition_region, F.lit("unknown"))
        )
    ).alias("region"),
    ingestion_timestamp.alias("ingestion_timestamp_raw"),
)

stats = (
    stats
    .withColumn(
        "ingestion_timestamp",
        F.to_timestamp("ingestion_timestamp_raw"),
    )
    .withColumn(
        "snapshot_date",
        F.to_date(
            F.coalesce(
                F.col("ingestion_timestamp"),
                F.current_timestamp(),
            )
        ),
    )
    .withColumn("_processed_at", F.current_timestamp())
    .filter(F.col("video_id").isNotNull())
    .drop("ingestion_timestamp_raw")
)

# A video may appear in multiple ingestion snapshots. Keep each snapshot;
# remove only duplicate video records within the same region and snapshot.
stats = stats.dropDuplicates(["video_id", "region", "snapshot_date"])

stats = stats.withColumn(
    "engagement_rate",
    F.when(
        F.col("views") > 0,
        (
            F.coalesce(F.col("likes"), F.lit(0))
            + F.coalesce(F.col("comment_count"), F.lit(0))
        ) / F.col("views"),
    ).otherwise(F.lit(None).cast("double")),
)

logger.info(f"API statistics output rows: {stats.count()}")
write_catalog_parquet(
    stats,
    SILVER_STATS_PATH,
    SILVER_STATS_TABLE,
    partition_cols=["region", "snapshot_date"],
)


# ---------------------------------------------------------------------------
# 2. API category reference JSON -> one row per category
# ---------------------------------------------------------------------------
raw_reference = read_catalog_table(BRONZE_DB, BRONZE_REFERENCE_TABLE)

if "items" not in raw_reference.columns:
    raise ValueError(
        "The API reference Catalog table has no 'items' column. "
        "Inspect the Glue table schema and confirm the crawler classified "
        "the category JSON response as a structured document."
    )

categories = raw_reference.withColumn(
    "item", F.explode_outer(F.col("items"))
)

if "_pipeline_metadata" in categories.columns:
    ref_metadata_region = F.col("_pipeline_metadata.region").cast("string")
else:
    ref_metadata_region = F.lit(None).cast("string")

if "region" in categories.columns:
    ref_partition_region = F.col("region").cast("string")
elif "partition_0" in categories.columns:
    ref_partition_region = F.col("partition_0").cast("string")
else:
    ref_partition_region = F.lit(None).cast("string")

categories = categories.select(
    F.col("item.id").cast("int").alias("category_id"),
    F.col("item.snippet.title").cast("string").alias("category_title"),
    F.col("item.snippet.assignable").cast("boolean").alias("assignable"),
    F.lower(
        F.trim(
            F.coalesce(
                ref_metadata_region,
                ref_partition_region,
                F.lit("unknown"),
            )
        )
    ).alias("region"),
    F.current_timestamp().alias("_processed_at"),
)

categories = (
    categories
    .filter(F.col("category_id").isNotNull())
    .dropDuplicates(["category_id", "region"])
)

logger.info(f"API reference output rows: {categories.count()}")
write_catalog_parquet(
    categories,
    SILVER_REFERENCE_PATH,
    SILVER_REFERENCE_TABLE,
    partition_cols=["region"],
)

job.commit()
logger.info("API Bronze-to-Silver job completed.")
