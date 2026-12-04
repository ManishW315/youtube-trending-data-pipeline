
import sys
import logging

from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.dynamicframe import DynamicFrame

from pyspark.sql import functions as F
from pyspark.sql.window import Window


# ============================================================
# JOB PARAMETERS
# ============================================================

args = getResolvedOptions(sys.argv, [
    "JOB_NAME",
    "silver_database",
    "gold_database",
    "gold_bucket",
    "static_stats_table",
    "static_reference_table",
    "api_stats_table",
    "api_reference_table",
])


# ============================================================
# JOB SETUP
# ============================================================

sc = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

job = Job(glueContext)
job.init(args["JOB_NAME"], args)

logger = glueContext.get_logger()

SILVER_DB = args["silver_database"]
GOLD_DB = args["gold_database"]
GOLD_BUCKET = args["gold_bucket"]

STATIC_STATS_TABLE = args["static_stats_table"]
STATIC_REFERENCE_TABLE = args["static_reference_table"]
API_STATS_TABLE = args["api_stats_table"]
API_REFERENCE_TABLE = args["api_reference_table"]


# ============================================================
# HELPER FUNCTIONS
# ============================================================

def read_catalog_table(table_name, transformation_ctx):
    """Read a Glue Catalog table into a Spark DataFrame."""

    logger.info(f"Reading Silver table: {table_name}")

    dyf = glueContext.create_dynamic_frame.from_catalog(
        database=SILVER_DB,
        table_name=table_name,
        transformation_ctx=transformation_ctx,
    )

    df = dyf.toDF()

    logger.info(
        f"Loaded {table_name}: {df.count()} records"
    )

    return df


def pick_column(df, candidates, default=None):
    """Return the first existing column from a candidate list."""

    for name in candidates:
        if name in df.columns:
            return F.col(name)

    return F.lit(default)


def normalize_statistics(df, source):
    """
    Normalize Static and YouTube API Silver schemas
    into a common analytics schema.
    """

    logger.info(f"Normalizing {source} statistics...")

    # Date column differs between the two sources.
    date_col = pick_column(
        df,
        ["trending_date_parsed", "snapshot_date"]
    )

    # Normalize metrics and dimensions.
    normalized = df.select(
        pick_column(df, ["video_id"]).cast("string").alias("video_id"),

        pick_column(df, ["title"]).cast("string").alias("title"),

        pick_column(
            df, ["channel_id"]
        ).cast("string").alias("channel_id"),

        pick_column(
            df, ["channel_title"]
        ).cast("string").alias("channel_title"),

        pick_column(
            df, ["category_id"]
        ).cast("string").alias("category_id"),

        date_col.cast("date").alias("snapshot_date"),

        pick_column(
            df, ["views"]
        ).cast("long").alias("views"),

        pick_column(
            df, ["likes"]
        ).cast("long").alias("likes"),

        pick_column(
            df, ["dislikes"], 0
        ).cast("long").alias("dislikes"),

        pick_column(
            df, ["comment_count"]
        ).cast("long").alias("comment_count"),

        F.upper(
            pick_column(df, ["region"], "UNKNOWN").cast("string")
        ).alias("region"),

        F.lit(source).alias("source"),
    )

    # Null-safe numeric metrics.
    normalized = (
        normalized
        .withColumn("views", F.coalesce(F.col("views"), F.lit(0)))
        .withColumn("likes", F.coalesce(F.col("likes"), F.lit(0)))
        .withColumn("dislikes", F.coalesce(F.col("dislikes"), F.lit(0)))
        .withColumn(
            "comment_count",
            F.coalesce(F.col("comment_count"), F.lit(0))
        )
        .withColumn(
            "engagement_rate",
            F.when(
                F.col("views") > 0,
                (F.col("likes") + F.col("comment_count"))
                / F.col("views")
            ).otherwise(F.lit(0.0))
        )
    )

    # Remove unusable records.
    normalized = normalized.filter(
        F.col("video_id").isNotNull()
        & F.col("snapshot_date").isNotNull()
    )

    return normalized


def build_category_lookup(ref_df):
    """Build a normalized category ID -> category name lookup."""

    columns = ref_df.columns

    # Identify category ID.
    if "category_id" in columns:
        category_id = F.col("category_id")

    elif "id" in columns:
        category_id = F.col("id")

    else:
        raise ValueError(
            f"No category ID column found. Columns: {columns}"
        )

    # Identify category name.
    if "category_name" in columns:
        category_name = F.col("category_name")

    elif "category_title" in columns:
        category_name = F.col("category_title")

    elif "snippet_title" in columns:
        category_name = F.col("snippet_title")

    elif "snippet.title" in columns:
        category_name = F.col("`snippet.title`")

    elif "snippet" in columns:
        category_name = F.col("snippet.title")

    else:
        raise ValueError(
            f"No category name column found. Columns: {columns}"
        )

    lookup = ref_df.select(
        category_id.cast("string").alias("category_id"),
        category_name.cast("string").alias("category_name")
    )

    lookup = lookup.filter(
        F.col("category_id").isNotNull()
    )

    # Prefer a unique category per region when region is available.
    dedup_columns = (
        ["category_id", "region"]
        if "region" in lookup.columns
        else ["category_id"]
    )

    return lookup.dropDuplicates(dedup_columns)


def write_gold_table(df, table_name, output_path):
    """
    Full-refresh Gold output.
    Clears the existing output path before writing,
    then updates the Glue Catalog table.
    """

    logger.info(f"Writing Gold table: {table_name}")

    row_count = df.count()

    if row_count == 0:
        raise ValueError(
            f"Refusing to overwrite {table_name} with zero rows."
        )

    # Full refresh: remove existing files under this table prefix.
    glueContext.purge_s3_path(
        output_path,
        options={"retentionPeriod": 0}
    )

    dyf = DynamicFrame.fromDF(
        df,
        glueContext,
        table_name
    )

    sink = glueContext.getSink(
        connection_type="s3",
        path=output_path,
        enableUpdateCatalog=True,
        updateBehavior="UPDATE_IN_DATABASE",
        partitionKeys=["region"],
    )

    sink.setCatalogInfo(
        catalogDatabase=GOLD_DB,
        catalogTableName=table_name,
    )

    sink.setFormat(
        "glueparquet",
        compression="snappy",
    )

    sink.writeFrame(dyf)

    logger.info(
        f"Written {row_count} rows to {output_path}"
    )


# ============================================================
# STEP 1: READ SILVER TABLES
# ============================================================

logger.info("Starting Silver to Gold transformation...")

static_df = read_catalog_table(
    STATIC_STATS_TABLE,
    "read_static_silver"
)

api_df = read_catalog_table(
    API_STATS_TABLE,
    "read_api_silver"
)


# ============================================================
# STEP 2: NORMALIZE AND UNION STATISTICS
# ============================================================

static_normalized = normalize_statistics(
    static_df,
    "static"
)

api_normalized = normalize_statistics(
    api_df,
    "youtube_api"
)

stats_df = static_normalized.unionByName(
    api_normalized
)

logger.info(
    f"Combined statistics records: {stats_df.count()}"
)


# ============================================================
# STEP 3: CATEGORY LOOKUP
# ============================================================

logger.info("Reading API category reference data...")

static_ref_df = read_catalog_table(
    STATIC_REFERENCE_TABLE,
    "read_static_reference"
)

api_ref_df = read_catalog_table(
    API_REFERENCE_TABLE,
    "read_api_reference"
)

static_category_lookup = build_category_lookup(static_ref_df)
api_category_lookup = build_category_lookup(api_ref_df)

category_lookup = (
    static_category_lookup
    .unionByName(api_category_lookup)
    .dropDuplicates(["category_id"])
)

stats_df = (
    stats_df
    .join(
        F.broadcast(category_lookup),
        on="category_id",
        how="left",
    )
    .withColumn(
        "category_name",
        F.coalesce(F.col("category_name"), F.lit("Unknown"))
    )
)

logger.info("Category lookup completed.")


# ============================================================
# GOLD TABLE 1: TRENDING ANALYTICS
# ============================================================

logger.info("Building trending_analytics...")

trending = (
    stats_df
    .groupBy("source", "region", "snapshot_date")
    .agg(
        F.countDistinct("video_id").alias("total_videos"),
        F.sum("views").alias("total_views"),
        F.sum("likes").alias("total_likes"),
        F.sum("dislikes").alias("total_dislikes"),
        F.sum("comment_count").alias("total_comments"),
        F.avg("views").alias("avg_views_per_video"),
        F.avg("engagement_rate").alias("avg_engagement_rate"),
        F.max("views").alias("max_views"),
        F.countDistinct("channel_title").alias("unique_channels"),
        F.countDistinct("category_id").alias("unique_categories"),
    )
    .withColumn("_aggregated_at", F.current_timestamp())
)

trending_path = (
    f"s3://{GOLD_BUCKET}/youtube/trending_analytics/"
)

write_gold_table(
    trending,
    "trending_analytics",
    trending_path,
)


# ============================================================
# GOLD TABLE 2: CHANNEL ANALYTICS
# ============================================================

logger.info("Building channel_analytics...")

channel = (
    stats_df
    .groupBy("source", "region", "channel_title")
    .agg(
        F.countDistinct("video_id").alias("total_videos"),
        F.sum("views").alias("total_views"),
        F.sum("likes").alias("total_likes"),
        F.sum("comment_count").alias("total_comments"),
        F.avg("views").alias("avg_views_per_video"),
        F.avg("engagement_rate").alias("avg_engagement_rate"),
        F.max("views").alias("peak_views"),
        F.countDistinct("snapshot_date").alias("times_trending"),
        F.min("snapshot_date").alias("first_trending"),
        F.max("snapshot_date").alias("last_trending"),
        F.collect_set("category_name").alias("categories"),
    )
)

# Rank channels within each source and region.
window_rank = (
    Window
    .partitionBy("source", "region")
    .orderBy(F.col("total_views").desc())
)

channel = (
    channel
    .withColumn(
        "rank_in_region",
        F.row_number().over(window_rank)
    )
    .withColumn("_aggregated_at", F.current_timestamp())
)

channel_path = (
    f"s3://{GOLD_BUCKET}/youtube/channel_analytics/"
)

write_gold_table(
    channel,
    "channel_analytics",
    channel_path,
)


# ============================================================
# GOLD TABLE 3: CATEGORY ANALYTICS
# ============================================================

logger.info("Building category_analytics...")

category = (
    stats_df
    .groupBy(
        "source",
        "region",
        "snapshot_date",
        "category_id",
        "category_name",
    )
    .agg(
        F.countDistinct("video_id").alias("video_count"),
        F.sum("views").alias("total_views"),
        F.sum("likes").alias("total_likes"),
        F.sum("comment_count").alias("total_comments"),
        F.avg("engagement_rate").alias("avg_engagement_rate"),
        F.countDistinct("channel_title").alias("unique_channels"),
    )
)

# Category share of views per source, region and date.
window_total = Window.partitionBy(
    "source",
    "region",
    "snapshot_date",
)

category = (
    category
    .withColumn(
        "view_share_pct",
        F.when(
            F.sum("total_views").over(window_total) > 0,
            F.round(
                F.col("total_views")
                / F.sum("total_views").over(window_total)
                * 100,
                2,
            )
        ).otherwise(F.lit(0.0))
    )
    .withColumn("_aggregated_at", F.current_timestamp())
)

category_path = (
    f"s3://{GOLD_BUCKET}/youtube/category_analytics/"
)

write_gold_table(
    category,
    "category_analytics",
    category_path,
)


# ============================================================
# JOB COMPLETION
# ============================================================

logger.info("All Gold tables created successfully.")

job.commit()
