# YouTube Trending Data Pipeline

An end-to-end AWS Data Engineering project that ingests YouTube trending
video data from historical Kaggle datasets and the YouTube Data API,
processes it through a Bronze-Silver-Gold data lake architecture, and
makes analytical datasets available through Amazon Athena.

The project demonstrates cloud-based data ingestion, distributed ETL
processing, data quality validation, workflow orchestration, and
analytical data modeling using AWS services and Python.

## Architecture

``` mermaid
flowchart TD
    A[Kaggle Historical Dataset] --> B[Python Ingestion Scripts]
    B --> C[(Amazon S3 - Bronze)]

    D[YouTube Data API v3] --> E[AWS Lambda - API Ingestion]
    E --> C

    F[Amazon EventBridge Scheduler] --> G[AWS Step Functions]
    G --> E

    G --> H[AWS Glue - Bronze to Silver]
    C --> H
    H --> I[(Amazon S3 - Silver)]

    H --> J[AWS Lambda - Data Quality Checks]
    J --> K[AWS Glue - Silver to Gold]
    I --> K

    K --> L[(Amazon S3 - Gold)]
    L --> M[Amazon Athena]
    M --> N[Analytical Queries]

    G --> O[Amazon SNS - Notifications]
```

## Key Features

-   **Multiple data sources:** Historical YouTube trending data from
    Kaggle and current video statistics from YouTube Data API v3.
-   **AWS-based data lake:** Organized storage using Bronze, Silver, and
    Gold layers on Amazon S3.
-   **Distributed ETL processing:** PySpark-based transformations using
    AWS Glue.
-   **Serverless ingestion:** AWS Lambda for YouTube API integration.
-   **Workflow orchestration:** AWS Step Functions to coordinate
    ingestion, transformations, and data quality checks.
-   **Data quality validation:** Lambda-based checks on Silver-layer
    datasets.
-   **Analytical querying:** Amazon Athena for querying curated
    Gold-layer data.
-   **Automated scheduling:** EventBridge Scheduler for scheduled
    pipeline execution.
-   **Notifications:** Amazon SNS for pipeline notifications.

## Data Sources

### 1. Historical Dataset --- Kaggle

The project uses the [YouTube Trending Video
Dataset](https://www.kaggle.com/datasets/datasnaek/youtube-new), which
contains historical trending video statistics across multiple countries.

Some of the available attributes include:

-   Video ID
-   Video title
-   Channel title
-   Category ID
-   Publish time
-   Views, likes, and dislikes
-   Comment count
-   Video description
-   Trending date

Historical CSV files are downloaded using Python scripts and uploaded to
Amazon S3.

### 2. YouTube Data API v3

The YouTube Data API is used to retrieve video statistics and category
reference information.

The ingestion process uses:

-   `videos.list` --- Retrieves video statistics and metadata.
-   `videoCategories.list` --- Retrieves video category information.

The API ingestion Lambda stores raw JSON responses in the Bronze layer,
organized by region and ingestion date.

**Note:** API statistics represent snapshots collected during ingestion.
They should be interpreted separately from the historical Kaggle
records.

## Data Lake Architecture

The project follows the Medallion Architecture.

### Bronze Layer --- Raw Data

**Purpose:** Store source data in its original form.

Sources: - Kaggle historical CSV datasets. - YouTube Data API JSON
responses. - YouTube category reference data.

Storage: - Amazon S3 - AWS Glue Data Catalog

Example S3 structure:

``` text
bronze/
├── youtube-trending/
│   └── raw_statistics/
│       ├── US/
│       ├── CA/
│       ├── GB/
│       └── IN/
│
└── youtube/
    ├── raw_statistics_yt_api/
    └── raw_statistics_reference_data_yt_api/
```

### Silver Layer --- Cleaned and Transformed Data

**Purpose:** Convert raw source data into structured, query-friendly
datasets.

Processing: - CSV and JSON ingestion. - Schema standardization. - Data
type conversions. - Null and malformed record handling. -
Deduplication. - Date and timestamp transformations. - Category
reference data processing. - Derived metrics such as engagement rate.

Storage format: Parquet.

Separate Glue jobs process the Kaggle and YouTube API datasets because
their source schemas and structures differ.

### Gold Layer --- Analytics-Ready Data

**Purpose:** Provide curated datasets for analytical queries.

The Gold transformation combines standardized historical and API
datasets and creates analytical outputs.

The current Gold datasets include:

  Dataset                Purpose
  ---------------------- -----------------------------------
  `trending_analytics`   Video-level trending statistics
  `channel_analytics`    Channel-level analytical metrics
  `category_analytics`   Category-level analytical metrics

Storage: - Amazon S3 - AWS Glue Data Catalog

Amazon Athena is used to query these datasets using SQL.

## AWS Services Used

  Service                        Responsibility
  ------------------------------ ------------------------------------------
  Amazon S3                      Data lake storage
  AWS Lambda                     API ingestion and data quality checks
  AWS Glue                       Distributed ETL processing using PySpark
  AWS Glue Data Catalog          Table metadata and schema management
  AWS Step Functions             Pipeline orchestration
  Amazon EventBridge Scheduler   Scheduled workflow execution
  Amazon Athena                  Serverless SQL analytics
  Amazon SNS                     Pipeline notifications
  AWS IAM                        Access control and permissions

## Pipeline Workflow

The automated API pipeline is orchestrated using AWS Step Functions.

1.  **Scheduled trigger:** EventBridge Scheduler starts the Step
    Functions state machine.
2.  **API ingestion:** Lambda retrieves YouTube video statistics and
    category reference data.
3.  **Bronze storage:** Raw API responses are stored in Amazon S3.
4.  **Bronze-to-Silver transformation:** AWS Glue processes the API data
    and produces structured Parquet datasets.
5.  **Data quality validation:** Lambda executes data quality checks
    against Silver-layer tables using Athena.
6.  **Silver-to-Gold transformation:** AWS Glue combines and transforms
    the Silver datasets into analytical outputs.
7.  **Gold storage:** Curated datasets are stored in Amazon S3 and
    registered in the Glue Data Catalog.
8.  **Notifications:** Amazon SNS is used for pipeline notifications.

The historical Kaggle dataset follows a separate initial ingestion
process using Python scripts and a dedicated Bronze-to-Silver Glue job.

## Repository Structure

``` text
youtube_trending_data_pipeline/
│
├── data/
│   ├── raw/
│   └── sample_data/
│
├── glue_jobs/
│   ├── bronze_to_silver_static/
│   ├── bronze_to_silver_api/
│   └── silver_to_gold_analytics/
│
├── infrastructure/
│   └── iam/
│       └── policies/
│
├── lambdas/
│   ├── dq_checks/
│   └── youtube_data_api_integration/
│
├── logs/
│
├── notebook_test/
│
├── scripts/
│   ├── download_kaggle_dataset/
│   └── upload_to_s3/
│
├── step_functions/
│
└── youtube_pipeline/
    ├── ingestion/
    │   └── kaggle_dataset/
    │
    └── storage/
        └── s3_store/
```

## S3 Data Lake Buckets

The project uses separate S3 buckets to organize data by processing
layer and purpose.

  ------------------------------------------------------------------------------
  Bucket                                     Purpose
  ------------------------------------------ -----------------------------------
  `yt-trending-de-bronze-ap-south-1-dev`     Raw source data

  `yt-trending-de-silver-ap-south-1-dev`     Cleaned and transformed data

  `yt-trending-de-gold-ap-south-1-dev`       Analytics-ready datasets

  `yt-trending-de-scripts-ap-south-1-dev`    Pipeline scripts and supporting
                                             assets

  `yt-trending-de-athena-query-result-dev`   Athena query results
  ------------------------------------------------------------------------------

**AWS Region:** `ap-south-1` (Mumbai)

## Data Quality Checks

A dedicated Lambda function performs validation of Silver-layer datasets
using Athena queries.

The implemented checks include:

-   Minimum row count validation.
-   Null percentage checks on critical columns.
-   Expected schema validation.
-   Numeric range validation for metrics such as views.
-   Data freshness validation when ingestion or processing timestamps
    are available.

These checks help identify unexpected data issues before the Gold
transformation.

## Querying with Amazon Athena

Once the Gold datasets are registered in the Glue Data Catalog, they can
be queried using Amazon Athena.

Example queries:

**1. Top trending videos by views**

``` sql
SELECT
    video_id,
    title,
    channel_title,
    views,
    region
FROM yt_data_pipeline_gold_dev.trending_analytics
ORDER BY views DESC
LIMIT 10;
```

**2. Channel-level analytics**

``` sql
SELECT *
FROM yt_data_pipeline_gold_dev.channel_analytics
LIMIT 10;
```

**3. Category-level analytics**

``` sql
SELECT *
FROM yt_data_pipeline_gold_dev.category_analytics
LIMIT 10;
```

The example queries should be adjusted to match the final Gold table
schemas.

## Setup and Configuration

### Prerequisites

-   Python 3.10+
-   [uv](https://docs.astral.sh/uv/)
-   AWS account with appropriate IAM permissions
-   AWS CLI
-   Kaggle account and API credentials
-   YouTube Data API v3 key

### 1. Clone the Repository

``` bash
git clone https://github.com/ManishW315/youtube-trending-data-pipeline.git

cd youtube-trending-data-pipeline
```

### 2. Set Up the Python Environment

If the repository contains a `pyproject.toml` and `uv.lock`:

``` bash
uv sync
```

### 3. Configure AWS Credentials

Configure an AWS CLI profile:

``` bash
aws configure --profile youtube-dev
```

Verify the identity:

``` bash
aws sts get-caller-identity --profile youtube-dev
```

### 4. Configure API Credentials

Configure the required environment variables for the YouTube API
ingestion Lambda:

``` text
YOUTUBE_API_KEY
S3_BUCKET_BRONZE
```

The Lambda function also supports region configuration through its
environment variables.

Configure Kaggle credentials separately for historical dataset
downloads.

**Important:** Never commit API keys, AWS credentials, Kaggle
credentials, or other secrets to GitHub.

### 5. AWS Resource Configuration

The AWS resources must be configured with the appropriate:

-   S3 buckets and folder prefixes.
-   IAM execution roles and permissions.
-   Glue databases, tables, and jobs.
-   Lambda functions and environment variables.
-   Step Functions state machine.
-   EventBridge Scheduler.
-   Athena query result location.
-   SNS topic and subscriptions.

Refer to the project configuration and AWS resource definitions for the
actual deployment settings.

## Security and Access Management

IAM roles and policies are used to follow the principle of least
privilege.

Separate permissions are maintained for the different AWS services and
pipeline components.

Examples include:

-   Lambda permissions for writing raw data to S3.
-   Glue permissions for reading Bronze data and writing Silver and Gold
    datasets.
-   Step Functions permissions for invoking Lambda and starting Glue
    jobs.
-   Athena and Glue Catalog permissions for data quality validation.

IAM policy JSON files are maintained under:

``` text
infrastructure/iam/policies/
```

## Future Improvements

Potential improvements to make the pipeline more production-ready:

-   Infrastructure provisioning using Terraform.
-   Incremental processing and idempotent pipeline execution.
-   Automated backfill and recovery mechanisms.
-   Improved failure handling and data quarantine.
-   Unit and integration testing.
-   CI/CD deployment workflows.
-   Centralized monitoring, metrics, and alerting.
-   Optimized analytical data models and query performance.

## Technologies

**Languages:** Python, SQL

**Data Processing:** PySpark, AWS Glue

**Cloud:** AWS S3, Lambda, Glue, Step Functions, Athena, EventBridge,
SNS, IAM

**Storage Formats:** CSV, JSON, Parquet

**Tools:** Git, GitHub, uv, AWS CLI