
import sys
import logging

from awsglue.context import GlueContext
from awsglue.dynamicframe import DynamicFrame
from awsglue.job import Job
from awsglue.utils import getResolvedOptions

from pyspark.context import SparkContext
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType
from pyspark.sql.window import Window

# ---------------------------------------------------------------------------
# 1. Job arguments
# ---------------------------------------------------------------------------

REQUIRED_ARGS = [
    "JOB_NAME",
    "bronze_database",
    "bronze_statistics_table",
    "silver_bucket",
    "silver_database",
    "silver_statistics_table",
]

args = getResolvedOptions(sys.argv, REQUIRED_ARGS)


def optional_arg(name, default=None):
    flag = f"--{name}"

    try:
        index = sys.argv.index(flag)
        return sys.argv[index + 1]
    except (ValueError, IndexError):
        return default


BRONZE_REFERENCE_TABLE = optional_arg("bronze_reference_table")
SILVER_REFERENCE_TABLE = optional_arg("silver_reference_table")


# ---------------------------------------------------------------------------
# 2. Glue and Spark initialization
# ---------------------------------------------------------------------------

sc = SparkContext.getOrCreate()
glue_context = GlueContext(sc)
spark = glue_context.spark_session

job = Job(glue_context)
job.init(args["JOB_NAME"], args)

logger = logging.getLogger()
logger.setLevel(logging.INFO)


# ---------------------------------------------------------------------------
# 3. Configuration
# ---------------------------------------------------------------------------

BRONZE_DB = args["bronze_database"]
BRONZE_STATS_TABLE = args["bronze_statistics_table"]

SILVER_BUCKET = args["silver_bucket"]
SILVER_DB = args["silver_database"]
SILVER_STATS_TABLE = args["silver_statistics_table"]

BRONZE_STATS_PATH = (
    "s3://yt-trending-de-bronze-ap-south-1-dev/"
    "youtube-trending/raw_statistics/"
)

SILVER_STATS_PATH = (
    f"s3://{SILVER_BUCKET}/youtube/static/statistics/"
)

SILVER_REFERENCE_PATH = (
    f"s3://{SILVER_BUCKET}/youtube/static/reference_data/"
)


# ---------------------------------------------------------------------------
# 4. Read Kaggle CSV directly from S3 using Spark
# ---------------------------------------------------------------------------

def read_kaggle_csv():
    """
    Read country-specific Kaggle CSV files directly from S3.

    Folder structure:
        raw_statistics/CA/CAvideos.csv
        raw_statistics/DE/DEvideos.csv
        raw_statistics/IN/INvideos.csv

    Region is derived from the source file path.
    """

    logger.info(
        f"Reading Kaggle CSV files from: {BRONZE_STATS_PATH}"
    )

    csv_schema = StructType([
        StructField("video_id", StringType(), True),
        StructField("trending_date", StringType(), True),
        StructField("title", StringType(), True),
        StructField("channel_title", StringType(), True),
        StructField("category_id", StringType(), True),
        StructField("publish_time", StringType(), True),
        StructField("tags", StringType(), True),
        StructField("views", StringType(), True),
        StructField("likes", StringType(), True),
        StructField("dislikes", StringType(), True),
        StructField("comment_count", StringType(), True),
        StructField("thumbnail_link", StringType(), True),
        StructField("comments_disabled", StringType(), True),
        StructField("ratings_disabled", StringType(), True),
        StructField("video_error_or_removed", StringType(), True),
        StructField("description", StringType(), True),
        StructField("_corrupt_record", StringType(), True),
    ])

    df = (
        spark.read
        .format("csv")
        .schema(csv_schema)
        .option("header", "true")
        .option("sep", ",")
        .option("quote", '"')
        .option("multiLine", "true")
        .option("mode", "PERMISSIVE")
        .option(
            "columnNameOfCorruptRecord",
            "_corrupt_record"
        )
        .option("pathGlobFilter", "*.csv")
        .load(BRONZE_STATS_PATH)
    )

    # Add source file path to every row.
    df = df.withColumn(
        "_source_file",
        F.input_file_name()
    )

    return df


# ---------------------------------------------------------------------------
# 5. Read JSON reference table from Glue Catalog
# ---------------------------------------------------------------------------

def read_catalog_table(database, table):

    logger.info(
        f"Reading Glue Catalog table: {database}.{table}"
    )

    dyf = glue_context.create_dynamic_frame.from_catalog(
        database=database,
        table_name=table,
        transformation_ctx=f"read_{table}",
    )

    return dyf.toDF()


# ---------------------------------------------------------------------------
# 6. Helpers
# ---------------------------------------------------------------------------

def existing_col(df, candidates, data_type="string"):
    """
    Return the first existing column, or a typed NULL.
    """

    for name in candidates:
        if name in df.columns:
            return F.col(name)

    return F.lit(None).cast(data_type)


def add_region_column(df):
    """
    Derive region from the country folder in the S3 source path.

    Example:
        raw_statistics/CA/CAvideos.csv -> ca
    """

    if "region" in df.columns:
        return df.withColumn(
            "region",
            F.lower(
                F.trim(F.col("region").cast("string"))
            )
        )

    if "_source_file" in df.columns:

        df = df.withColumn(
            "region",
            F.lower(
                F.regexp_extract(
                    F.col("_source_file"),
                    r"raw_statistics/([^/]+)/[^/]+$",
                    1
                )
            )
        )

        return df

    raise ValueError(
        "Unable to derive region from CSV source path."
    )


def write_catalog_parquet(
    df,
    path,
    table_name,
    partition_cols=None
):
    """
    Write Parquet to S3 and update the Glue Catalog table.
    """

    dyf = DynamicFrame.fromDF(
        df,
        glue_context,
        f"dyf_{table_name}",
    )

    sink = glue_context.getSink(
        connection_type="s3",
        path=path,
        enableUpdateCatalog=True,
        updateBehavior="UPDATE_IN_DATABASE",
        partitionKeys=partition_cols or [],
        transformation_ctx=f"sink_{table_name}",
    )

    sink.setCatalogInfo(
        catalogDatabase=SILVER_DB,
        catalogTableName=table_name,
    )

    sink.setFormat(
        "glueparquet",
        compression="snappy",
    )

    sink.writeFrame(dyf)

    logger.info(
        f"Wrote {table_name} to {path}"
    )


# ---------------------------------------------------------------------------
# 7. Kaggle statistics: CSV -> cleaned, typed Parquet
# ---------------------------------------------------------------------------

raw_stats = read_kaggle_csv()

logger.info("Kaggle CSV schema:")
raw_stats.printSchema()


# ---------------------------------------------------------------------------
# 7.1 Cache and inspect malformed CSV records
# ---------------------------------------------------------------------------

raw_stats = raw_stats.cache()

# Materialize the parsed DataFrame before querying corrupt records.
total_rows = raw_stats.count()

corrupt_records = raw_stats.filter(
    F.col("_corrupt_record").isNotNull()
)

corrupt_count = corrupt_records.count()

logger.info(f"Total CSV rows read: {total_rows}")
logger.info(f"Malformed CSV rows dropped: {corrupt_count}")


if corrupt_count > 0:

    logger.warning(
        "Sample malformed CSV records:"
    )

    corrupt_records.select(
        "_source_file",
        "_corrupt_record",
    ).show(
        10,
        truncate=False
    )


# Drop malformed records instead of failing the job.
raw_stats = (
    raw_stats
    .filter(F.col("_corrupt_record").isNull())
    .drop("_corrupt_record")
)

# Release cached DataFrame.
raw_stats.unpersist()

logger.info(
    "Continuing with valid CSV records."
)


# ---------------------------------------------------------------------------
# 7.2 Derive region from source file path
# ---------------------------------------------------------------------------

raw_stats = add_region_column(raw_stats)


# ---------------------------------------------------------------------------
# 7.3 Select and cast columns
# ---------------------------------------------------------------------------

stats = raw_stats.select(

    existing_col(
        raw_stats,
        ["video_id"]
    ).cast("string").alias("video_id"),

    existing_col(
        raw_stats,
        ["title"]
    ).cast("string").alias("title"),

    existing_col(
        raw_stats,
        ["channel_title"]
    ).cast("string").alias("channel_title"),

    existing_col(
        raw_stats,
        ["category_id"]
    ).cast("int").alias("category_id"),

    existing_col(
        raw_stats,
        ["trending_date"]
    ).cast("string").alias("trending_date_raw"),

    existing_col(
        raw_stats,
        ["publish_time"]
    ).cast("string").alias("publish_time_raw"),

    existing_col(
        raw_stats,
        ["tags"]
    ).cast("string").alias("tags"),

    existing_col(
        raw_stats,
        ["views"]
    ).cast("long").alias("views"),

    existing_col(
        raw_stats,
        ["likes"]
    ).cast("long").alias("likes"),

    existing_col(
        raw_stats,
        ["dislikes"]
    ).cast("long").alias("dislikes"),

    existing_col(
        raw_stats,
        ["comment_count"]
    ).cast("long").alias("comment_count"),

    existing_col(
        raw_stats,
        ["thumbnail_link"]
    ).cast("string").alias("thumbnail_link"),

    existing_col(
        raw_stats,
        ["comments_disabled"]
    ).cast("boolean").alias("comments_disabled"),

    existing_col(
        raw_stats,
        ["ratings_disabled"]
    ).cast("boolean").alias("ratings_disabled"),

    existing_col(
        raw_stats,
        ["video_error_or_removed"]
    ).cast("boolean").alias("video_error_or_removed"),

    existing_col(
        raw_stats,
        ["description"]
    ).cast("string").alias("description"),

    F.col("region"),
)


# ---------------------------------------------------------------------------
# 7.4 Parse dates and timestamps
# ---------------------------------------------------------------------------

# Kaggle dates commonly look like 17.14.11 (yy.dd.MM).

stats = (
    stats

    .withColumn(
        "trending_date",
        F.coalesce(
            F.to_date(
                "trending_date_raw",
                "yy.dd.MM"
            ),
            F.to_date("trending_date_raw"),
        )
    )

    .withColumn(
        "publish_time",
        F.coalesce(
            F.to_timestamp("publish_time_raw"),

            F.to_timestamp(
                "publish_time_raw",
                "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'",
            ),

            F.to_timestamp(
                "publish_time_raw",
                "yyyy-MM-dd'T'HH:mm:ss'Z'",
            ),
        )
    )

    .withColumn(
        "region",
        F.lower(F.trim(F.col("region")))
    )

    .withColumn(
        "_processed_at",
        F.current_timestamp()
    )

    .filter(
        F.col("video_id").isNotNull()
    )

    .filter(
        F.col("trending_date").isNotNull()
    )
)


# ---------------------------------------------------------------------------
# 7.5 Deduplicate records
# ---------------------------------------------------------------------------

# Keep one record per video, region and trending snapshot date.

dedupe_window = (
    Window
    .partitionBy(
        "video_id",
        "region",
        "trending_date"
    )
    .orderBy(
        F.col("publish_time").desc_nulls_last()
    )
)

stats = (
    stats

    .withColumn(
        "_row_num",
        F.row_number().over(dedupe_window)
    )

    .filter(
        F.col("_row_num") == 1
    )

    .drop(
        "_row_num",
        "trending_date_raw",
        "publish_time_raw"
    )
)


# ---------------------------------------------------------------------------
# 7.6 Calculate engagement rate
# ---------------------------------------------------------------------------

stats = stats.withColumn(
    "engagement_rate",

    F.when(
        F.col("views") > 0,

        (
            F.coalesce(F.col("likes"), F.lit(0))
            + F.coalesce(F.col("dislikes"), F.lit(0))
            + F.coalesce(F.col("comment_count"), F.lit(0))
        ) / F.col("views")

    ).otherwise(
        F.lit(None).cast("double")
    )
)


# ---------------------------------------------------------------------------
# 7.7 Write statistics to Silver
# ---------------------------------------------------------------------------

logger.info(
    f"Kaggle statistics output rows: {stats.count()}"
)

write_catalog_parquet(
    stats,
    SILVER_STATS_PATH,
    SILVER_STATS_TABLE,
    partition_cols=["region"],
)


# ---------------------------------------------------------------------------
# 8. Optional Kaggle category reference JSON -> Parquet
# ---------------------------------------------------------------------------

if BRONZE_REFERENCE_TABLE and SILVER_REFERENCE_TABLE:

    raw_ref = read_catalog_table(
        BRONZE_DB,
        BRONZE_REFERENCE_TABLE,
    )

    if "items" in raw_ref.columns:

        categories = raw_ref.select(
            F.explode_outer("items").alias("item")
        )

        categories = categories.select(

            F.col("item.id")
            .cast("int")
            .alias("category_id"),

            F.col("item.snippet.title")
            .cast("string")
            .alias("category_title"),

            F.col("item.snippet.assignable")
            .cast("boolean")
            .alias("assignable"),
        )

    else:

        categories = raw_ref.select(

            existing_col(
                raw_ref,
                ["id", "category_id"],
            )
            .cast("int")
            .alias("category_id"),

            existing_col(
                raw_ref,
                [
                    "snippet.title",
                    "snippet_title",
                    "category_title"
                ],
            )
            .cast("string")
            .alias("category_title"),

            existing_col(
                raw_ref,
                [
                    "snippet.assignable",
                    "snippet_assignable",
                    "assignable"
                ],
                "boolean",
            )
            .cast("boolean")
            .alias("assignable"),
        )


    categories = (
        categories

        .filter(
            F.col("category_id").isNotNull()
        )

        .dropDuplicates(
            ["category_id"]
        )

        .withColumn(
            "_processed_at",
            F.current_timestamp()
        )
    )


    logger.info(
        f"Kaggle reference output rows: {categories.count()}"
    )

    write_catalog_parquet(
        categories,
        SILVER_REFERENCE_PATH,
        SILVER_REFERENCE_TABLE,
    )

else:

    logger.info(
        "Kaggle reference table not configured; "
        "skipping reference-data transformation."
    )


# ---------------------------------------------------------------------------
# 9. Commit Glue job
# ---------------------------------------------------------------------------

job.commit()

logger.info(
    "Kaggle Bronze-to-Silver job completed."
)
