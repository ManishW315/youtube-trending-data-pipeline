from pathlib import Path

import boto3

from youtube_pipeline.config import AWS_PROFILE, logger


def upload_directory(
    local_dir: Path,
    bucket_name: str,
    json_prefix: str = "",
    csv_prefix: str = "",
    dynamic_prefix: bool = False,
) -> None:
    """Upload all files in a local directory to an S3 bucket."""

    if not local_dir.exists() or not local_dir.is_dir():
        raise ValueError(f"Invalid directory: {local_dir}")

    session = boto3.Session(profile_name=AWS_PROFILE)
    s3_client = session.client("s3")

    files = [file for file in local_dir.rglob("*") if file.is_file()]

    if not files:
        logger.warning("No files found in %s", local_dir)
        return

    for file_path in files:
        relative_path = file_path.relative_to(local_dir).as_posix()
        if relative_path.endswith("json"):
            if dynamic_prefix:
                keyword = relative_path.split("_category")[0]
                logger.info("Dynamic prefix enabled. Using keyword: %s", keyword)
            else:
                keyword = ""
            s3_key = (
                f"{json_prefix.rstrip('/')}/{keyword}/{relative_path}"
                if json_prefix
                else relative_path
            )
        elif relative_path.endswith("csv"):
            if dynamic_prefix:
                keyword = relative_path.split("videos")[0]
                logger.info("Dynamic prefix enabled. Using keyword: %s", keyword)
            else:
                keyword = ""
            s3_key = (
                f"{csv_prefix.rstrip('/')}/{keyword}/{relative_path}"
                if csv_prefix
                else relative_path
            )
        else:
            logger.warning(
                "Skipping file %s: unsupported file type",
                file_path,
            )
            continue

        s3_client.upload_file(
            str(file_path),
            bucket_name,
            s3_key,
        )

        logger.info("Uploaded %s to s3://%s/%s", file_path, bucket_name, s3_key)

    logger.info("Successfully uploaded %d files to S3", len(files))