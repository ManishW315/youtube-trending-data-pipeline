from youtube_pipeline.ingestion.kaggle_dataset import download_dataset


def main() -> None:
    path = download_dataset()
    print(f"Path to dataset files: {path}")


if __name__ == "__main__":
    main()
