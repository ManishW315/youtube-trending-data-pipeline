
import kagglehub

from youtube_pipeline.config import KAGGLE_DATASET_NAME, RAW_DATA_DIR, logger


def download_dataset() -> str:
    """Download the latest version of the configured Kaggle dataset."""
    RAW_DATA_DIR.mkdir(parents=True, exist_ok=True)

    path = kagglehub.dataset_download(
        KAGGLE_DATASET_NAME,
        output_dir=str(RAW_DATA_DIR),
    )

    logger.info("Dataset downloaded successfully to: %s", path)

    return path
