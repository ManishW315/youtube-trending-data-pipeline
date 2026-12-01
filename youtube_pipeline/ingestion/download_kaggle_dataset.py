import kagglehub
from youtube_pipeline.config import KAGGLE_DATASET_NAME as KAGGLE_DATASET, RAW_DATA_DIR

# Download latest version
path = kagglehub.dataset_download(KAGGLE_DATASET, output_dir=RAW_DATA_DIR)

print("Path to dataset files:", path)
