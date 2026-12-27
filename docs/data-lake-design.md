# Data Lake Architecture

## Storage

- Platform: Amazon S3
- Initial market: Toronto, Canada
- Architecture: Medallion Architecture
- Processing engine: PySpark / AWS Glue
- Orchestration: Apache Airflow

## Data Layers

| Layer | Purpose | Format |
|---|---|---|
| Bronze | Preserve original source data | CSV / CSV.gz |
| Silver | Cleaned and validated data | Parquet |
| Gold | Business analytics and ML features | Parquet |

## Data Organization

- Bronze: Organized by city and snapshot date.
- Silver: Organized by dataset, city and snapshot date.
- Gold: Organized by business use case.
- Models: Organized by model name and version.

## Data Quality Rules

- Listing IDs must be unique within a source snapshot.
- Calendar listing ID and date combinations must be unique within a snapshot.
- Review IDs must be unique within a source snapshot.
- Calendar and review listing IDs must reference valid listings from the corresponding snapshot.
- Neighbourhood names must match the reference dataset.
- Primary key values must not be NULL.

## Design Principles

- Preserve original source files.
- Retain historical snapshots.
- Ensure pipelines are idempotent.
- Separate storage from processing.
- Use least-privilege IAM permissions.
- Monitor AWS resource usage and costs.