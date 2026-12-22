# YouTube Data Engineering Pipeline on AWS

An end-to-end cloud-native data engineering pipeline that integrates historical YouTube datasets and live YouTube API data using a Medallion Architecture (Bronze, Silver, and Gold).

The pipeline automates data ingestion, transformation, validation, orchestration, and analytical aggregation across 10 countries using AWS serverless and managed data engineering services.

## Project Results

| Metric | Result |
|---|---:|
| Historical records processed | 375,942 |
| Clean historical records | 361,424 |
| Duplicate records removed | 14,518 |
| Historical data partitions | 1,967 |
| Gold analytics records | 75,012 |
| Countries covered | 10 |
| Lambda functions | 4 |
| AWS Glue ETL jobs | 2 |
| Successful end-to-end execution | 12 minutes 36 seconds |

Metrics are based on a verified pipeline execution.

## System Architecture

```mermaid
flowchart TD
    A[Kaggle Historical Dataset] --> C
    B[YouTube Data API] --> L1[Ingestion Lambda]
    L1 --> C[S3 Bronze Layer]

    C --> L2[Historical Reference Lambda]
    C --> L3[Live Transformation Lambda]
    C --> G1[Glue Bronze to Silver]

    L2 --> D[Silver Layer]
    L3 --> D
    G1 --> D

    D --> Q[Data Quality Lambda]
    Q --> V{Quality Passed?}
    V -->|Yes| G2[Glue Silver to Gold]
    V -->|No| F[Pipeline Failed]

    G2 --> E[S3 Gold Layer]
    E --> T1[Trending Analytics]
    E --> T2[Channel Analytics]
    E --> T3[Category Analytics]

    T1 --> H[Amazon Athena]
    T2 --> H
    T3 --> H

    SF[AWS Step Functions] -.-> L1
    SF -.-> L2
    SF -.-> L3
    SF -.-> G1
    SF -.-> Q
    SF -.-> G2

    style C fill:#cd7f32,color:#fff
    style D fill:#c0c0c0,color:#000
    style E fill:#ffd700,color:#000
    style F fill:#dc2626,color:#fff
    style SF fill:#9333ea,color:#fff
```

## Technology Stack

| Technology | Purpose |
|---|---|
| Amazon S3 | Cloud data lake storage |
| AWS Lambda | API ingestion, transformation and validation |
| AWS Glue | Distributed ETL processing |
| Apache Spark / PySpark | Large-scale data transformations |
| AWS Step Functions | Workflow orchestration |
| AWS Glue Data Catalog | Metadata and schema management |
| Amazon Athena | Serverless SQL analytics |
| AWS IAM | Resource access management |
| Python | Data engineering and automation |
| Pandas / AWS SDK for pandas | Serverless data processing |
| Apache Parquet | Columnar data storage |
| YouTube Data API v3 | Live data ingestion |
| Kaggle | Historical data source |

## Data Sources

### Historical Data

Historical YouTube trending video statistics and category metadata collected from Kaggle.

### Live Data

YouTube Data API v3 collects popular video statistics and category metadata.

Supported regions:

US, GB, CA, DE, FR, IN, JP, KR, MX, RU.

Each successful ingestion collects video and category responses across all configured regions.

## Medallion Architecture

### Bronze Layer

Stores raw source data without business transformations.

- Historical CSV statistics
- Historical JSON category metadata
- Live YouTube API JSON responses
- Region, date and hour partitioning
- Ingestion timestamps and source metadata

### Silver Layer

Transforms raw data into validated, structured Parquet datasets.

- Schema enforcement
- Data type conversion
- JSON flattening
- Date normalization
- Duplicate removal
- Invalid record quarantine
- Partitioned Parquet storage
- Glue Data Catalog registration

Historical statistics are deduplicated using video ID,
region and trending date.

### Gold Layer

Produces business-ready analytical datasets by combining
historical and live video statistics with category metadata.

| Analytics Table | Records |
|---|---:|
| trending_analytics | 1,987 |
| channel_analytics | 46,223 |
| category_analytics | 26,802 |
| Total | 75,012 |

Gold analytics include:

- Regional trending performance
- Channel performance and rankings
- Category popularity
- Engagement rates
- View share percentages
- Historical and live data comparisons

View counts represent cumulative views of observed videos,
not newly generated daily views.

Channel metrics represent observed videos rather than
complete channel-wide statistics.

## Data Quality Framework

A dedicated Lambda function validates all four Silver tables
using Amazon Athena and AWS Glue metadata.

Quality checks include:

- Schema validation
- Minimum record counts
- Critical-column null checks
- Negative metric detection
- Extreme view-count detection
- Regional coverage
- Duplicate detection
- Live data freshness

The Gold ETL job runs only when the data quality gate passes.

## Workflow Orchestration

AWS Step Functions coordinates the complete pipeline:

1. Execute live YouTube API ingestion.
2. Validate the ingestion response.
3. Run historical reference transformation, historical
   statistics ETL and live transformation in parallel.
4. Validate transformation results.
5. Execute the data quality framework.
6. Stop execution if quality checks fail.
7. Execute Silver-to-Gold ETL.
8. Complete the pipeline.

## Data Catalog

### Silver Tables

- clean_video_statistics
- clean_reference_data
- live_video_statistics
- live_reference_data

### Gold Tables

- trending_analytics
- channel_analytics
- category_analytics

## Repository Structure

```text
YouTube-Data-Pipeline-AWS/
├── architecture/
│   └── architecture.md
├── config/
│   └── environment.example.json
├── data_quality/
│   └── dq_lambda.py
├── glue_jobs/
│   ├── bronze_to_silver_statistics.py
│   └── silver_to_gold_analytics.py
├── iam/
│   ├── lambda/
│   ├── glue/
│   └── step_functions/
├── lambda/
│   ├── json_to_parquet/
│   ├── live_to_parquet/
│   └── youtube_api_ingestion/
├── scripts/
│   ├── aws_copy.sh
│   └── information.md
├── sql/
│   ├── analytics_queries.sql
│   └── validation_queries.sql
├── screenshots/
├── step_functions/
│   └── pipeline_orchestration.json
├── .gitignore
├── requirements.txt
└── README.md
```

## Deployment Overview

### Prerequisites

- AWS account
- Configured AWS CLI
- Python 3.11
- YouTube Data API key
- Historical YouTube dataset

### Install Local Dependencies

```bash
pip install -r requirements.txt
```

### Deployment Steps

1. Create the Bronze, Silver, Gold and scripts S3 buckets.
2. Create the Glue databases.
3. Configure IAM roles using the provided policy templates.
4. Upload the historical datasets to Bronze.
5. Deploy the four Lambda functions.
6. Configure Lambda environment variables.
7. Configure the AWS Glue ETL jobs.
8. Deploy the Step Functions state machine.
9. Execute the workflow.
10. Validate the resulting tables using Athena SQL queries.

Use config/environment.example.json as a configuration
reference. Replace account IDs, bucket names and resource
identifiers with deployment-specific values.

The repository provides source code and configuration
references rather than automated infrastructure provisioning.

## Security

- API keys are managed through environment variables.
- AWS credentials are excluded from version control.
- IAM roles provide service-specific permissions.
- Account-specific identifiers are sanitized where applicable.
- Raw datasets and generated Parquet files are excluded
  from GitHub.

## Current Limitations

- Historical reference data is currently stored in the scripts
  bucket while logically belonging to the Silver layer.
- Historical transformations and Gold aggregations use
  full-refresh processing.
- Automated scheduling is not yet configured.
- Individual example SQL queries require schema and
  execution validation.
- Infrastructure deployment requires manual configuration.

## Future Enhancements

- EventBridge-based automated scheduling
- Incremental ETL processing
- AWS Glue job bookmarks
- Amazon QuickSight dashboards
- CloudWatch monitoring and alerts
- AWS Secrets Manager integration
- Infrastructure as Code using Terraform
- Automated testing and CI/CD pipelines

## Author

Sahil Kasliwal

Data Engineering | Data Science | Cloud Computing

Northeastern University
