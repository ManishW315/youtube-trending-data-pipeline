
import json
import os
import logging
from datetime import datetime, timezone
from urllib.parse import unquote_plus

import boto3
import awswrangler as wr
import pandas as pd

# ---------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------

logger = logging.getLogger()
logger.setLevel(logging.INFO)

# ---------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------

SILVER_BUCKET = os.environ["S3_BUCKET_SILVER"]

GLUE_DB = os.environ.get(
    "GLUE_DB_SILVER",
    "yt_pipeline_silver_dev"
)

GLUE_TABLE = os.environ.get(
    "GLUE_TABLE_REFERENCE",
    "clean_reference_data"
)

SNS_TOPIC = os.environ.get("SNS_ALERT_TOPIC_ARN", "")

SILVER_PATH = (
    f"s3://{SILVER_BUCKET}/youtube/reference_data/"
)

# ---------------------------------------------------------------------
# AWS Clients
# ---------------------------------------------------------------------

s3_client = boto3.client("s3")
sns_client = boto3.client("sns")


# ---------------------------------------------------------------------
# Read JSON from S3
# ---------------------------------------------------------------------

def read_json_from_s3(bucket: str, key: str) -> dict:
    """Read a JSON object from S3."""

    response = s3_client.get_object(
        Bucket=bucket,
        Key=key
    )

    content = response["Body"].read().decode("utf-8")

    return json.loads(content)


# ---------------------------------------------------------------------
# Extract Region from S3 Key
# ---------------------------------------------------------------------

def extract_region(key: str) -> str:
    """
    Extract region from a Hive-style S3 partition.

    Example:
    youtube/.../region=US/date=2026-12-03/file.json
    """

    for part in key.split("/"):
        if part.startswith("region="):
            return part.split("=", 1)[1]

    raise ValueError(
        f"Region partition not found in S3 key: {key}"
    )


# ---------------------------------------------------------------------
# Validate Category Data
# ---------------------------------------------------------------------

def validate_category_data(df: pd.DataFrame) -> pd.DataFrame:
    """Validate and clean category reference data."""

    if df.empty:
        raise ValueError("Empty DataFrame - no category items found")

    required_cols = {"id", "snippet.title"}

    missing = required_cols - set(df.columns)

    if missing:
        raise ValueError(
            f"Missing required columns: {missing}"
        )

    # Remove duplicate categories based on ID
    before = len(df)

    df = df.drop_duplicates(
        subset=["id"],
        keep="last"
    )

    after = len(df)

    if before != after:
        logger.info(
            "Removed %d duplicate categories",
            before - after
        )

    return df


# ---------------------------------------------------------------------
# Transform One File
# ---------------------------------------------------------------------

def transform_reference_file(bucket: str, key: str) -> dict:
    """Read, validate and transform one reference JSON file."""

    logger.info(
        "Processing s3://%s/%s",
        bucket,
        key
    )

    # Read raw JSON
    raw_data = read_json_from_s3(bucket, key)

    # Extract category items
    if (
        "items" in raw_data
        and isinstance(raw_data["items"], list)
    ):
        df = pd.json_normalize(raw_data["items"])
    else:
        raise ValueError(
            "Expected an 'items' list in reference JSON"
        )

    logger.info("Raw shape: %s", df.shape)

    # Validate
    df = validate_category_data(df)

    # Extract region
    region = extract_region(key)

    # Add metadata
    df["_ingestion_timestamp"] = (
        datetime.now(timezone.utc).isoformat()
    )

    df["_source_file"] = key

    df["region"] = region

    logger.info(
        "Clean shape: %s | Region: %s",
        df.shape,
        region
    )

    return {
        "df": df,
        "region": region,
        "key": key
    }


# ---------------------------------------------------------------------
# Write Batch to Silver
# ---------------------------------------------------------------------

def write_to_silver(df: pd.DataFrame) -> dict:
    """Write transformed reference data to Silver as Parquet."""

    response = wr.s3.to_parquet(
        df=df,
        path=SILVER_PATH,
        dataset=True,
        database=GLUE_DB,
        table=GLUE_TABLE,
        partition_cols=["region"],
        mode="overwrite_partitions",
        schema_evolution=True
    )

    logger.info(
        "Successfully wrote Silver data to %s",
        SILVER_PATH
    )

    return response


# ---------------------------------------------------------------------
# SNS Alert
# ---------------------------------------------------------------------

def send_alert(subject: str, message: str):
    """Send an SNS notification if a topic is configured."""

    if SNS_TOPIC:
        sns_client.publish(
            TopicArn=SNS_TOPIC,
            Subject=subject[:100],
            Message=message
        )


# ---------------------------------------------------------------------
# Lambda Handler
# ---------------------------------------------------------------------

def lambda_handler(event, context):
    """
    Process multiple reference JSON files.

    Expected input:
    {
        "files": [
            {"bucket": "...", "key": "..."},
            {"bucket": "...", "key": "..."}
        ]
    }
    """

    files = event.get("files", [])

    if not files:
        raise ValueError(
            "No files supplied. Expected a non-empty 'files' list."
        )

    processed = []
    errors = []
    transformed_dfs = []

    logger.info(
        "Starting reference transformation for %d files",
        len(files)
    )

    # Process each input file
    for file_info in files:

        key = file_info.get("key", "unknown")

        try:
            bucket = file_info["bucket"]
            key = unquote_plus(key)

            result = transform_reference_file(
                bucket=bucket,
                key=key
            )

            transformed_dfs.append(result["df"])

            processed.append({
                "key": key,
                "region": result["region"],
                "rows": len(result["df"])
            })

        except Exception as e:

            logger.error(
                "Failed processing %s: %s",
                key,
                e,
                exc_info=True
            )

            errors.append({
                "key": key,
                "error": str(e)
            })

    # Write all successfully transformed files together
    if transformed_dfs:

        try:
            combined_df = pd.concat(
                transformed_dfs,
                ignore_index=True
            )

            write_to_silver(combined_df)

        except Exception as e:

            logger.error(
                "Silver write failed: %s",
                e,
                exc_info=True
            )

            errors.append({
                "key": "silver_write",
                "error": str(e)
            })

            processed = []

    # Send notification on failure
    if errors:

        send_alert(
            subject="[YT Pipeline] Silver reference transformation failed",
            message=json.dumps(
                {
                    "processed": processed,
                    "errors": errors
                },
                indent=2
            )
        )

    summary = {
        "status": (
            "FAILED" if errors
            else "SUCCEEDED"
        ),
        "total_files": len(files),
        "processed_files": len(processed),
        "failed_files": len(errors),
        "processed": processed,
        "errors": errors
    }

    logger.info(
        "Transformation summary: %s",
        json.dumps(summary)
    )

    # Raise an error so Step Functions can detect failure
    if errors:
        raise RuntimeError(
            json.dumps(summary)
        )

    return summary
