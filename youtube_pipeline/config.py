import os
from pathlib import Path
import logging
from logging.handlers import RotatingFileHandler
from rich.logging import RichHandler

PROJECT_ROOT = Path(__file__).resolve().parent.parent

KAGGLE_DATASET_NAME = "datasnaek/youtube-new"
RAW_DATA_DIR = PROJECT_ROOT / "data" / "raw"

AWS_PROFILE = "youtube-dev"

BRONZE_BUCKET_NAME = "yt-trending-de-bronze-ap-south-1-dev"

S3_JSON_PREFIX = "youtube-trending/raw_statistics_reference_data"
S3_CSV_PREFIX = "youtube-trending/raw_statistics"

# logging configuration
LOGS_PATH = PROJECT_ROOT / "logs"

# Create logs folder
os.makedirs(LOGS_PATH, exist_ok=True)

# Get root logger
logger = logging.getLogger()
logger.setLevel(logging.INFO)

# Create handlers
console_handler = RichHandler(markup=True)
console_handler.setLevel(logging.INFO)

info_handler = RotatingFileHandler(
    filename=Path(LOGS_PATH, "info.log"),
    maxBytes=10485760,
    backupCount=10,
)
info_handler.setLevel(logging.INFO)

error_handler = RotatingFileHandler(
    filename=Path(LOGS_PATH, "error.log"),
    maxBytes=10485760,
    backupCount=10,
)
error_handler.setLevel(logging.ERROR)

# Create formatters
minimal_formatter = logging.Formatter(fmt="%(message)s")
detailed_formatter = logging.Formatter(fmt="%(levelname)s %(asctime)s [%(name)s:%(filename)s:%(funcName)s:%(lineno)d]\n%(message)s\n")

console_handler.setFormatter(fmt=minimal_formatter)
info_handler.setFormatter(fmt=detailed_formatter)
error_handler.setFormatter(fmt=detailed_formatter)
logger.addHandler(hdlr=console_handler)
logger.addHandler(hdlr=info_handler)
logger.addHandler(hdlr=error_handler)
