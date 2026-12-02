from youtube_pipeline.config import (
    BRONZE_BUCKET_NAME,
    RAW_DATA_DIR,
    S3_JSON_PREFIX,
    S3_CSV_PREFIX
)
from youtube_pipeline.storage.s3_store import upload_directory


def main() -> None:
    upload_directory(
        local_dir=RAW_DATA_DIR,
        bucket_name=BRONZE_BUCKET_NAME,
        json_prefix=S3_JSON_PREFIX,
        csv_prefix=S3_CSV_PREFIX,
        dynamic_prefix=True,
    )


if __name__ == "__main__":
    main()