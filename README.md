# End-to-End E-Commerce Data Engineering Lakehouse

## Project Overview

A production-style data engineering portfolio project built
using Databricks Free Edition, PySpark, SQL and Delta Lake.

The project implements multi-format data ingestion,
data quality validation, incremental processing,
dimensional modelling and workflow orchestration
using Medallion Architecture.

## Technologies

- Databricks Free Edition
- Apache Spark
- PySpark
- Python
- SQL
- Delta Lake
- Unity Catalog
- Databricks Lakeflow Jobs
- Git and GitHub

## Architecture

```mermaid
flowchart TD
    A[CSV and JSON Source Files] --> B[Bronze Delta Tables]
    B --> C[PySpark Data Transformation]
    C --> D[Silver Cleaned Tables]
    C --> E[Quarantine Table]
    D --> F[Gold Fact and Dimension Tables]
    F --> G[Business KPIs]
    H[Incremental Source Changes] --> I[Delta MERGE and Watermark]
    I --> D
    J[Databricks Jobs] --> I
```

## Key Features

- Structured and semi-structured data ingestion
- Bronze, Silver and Gold Medallion Architecture
- Data type conversion and deduplication
- Referential integrity validation
- Quarantine tables with rejection reasons
- Automated record reconciliation
- Delta Lake MERGE and upsert operations
- Watermark-based incremental processing
- Idempotent batch processing
- SCD Type 2 customer history demonstration
- Star schema dimensional modelling
- Business KPI calculations
- Notebook workflow orchestration

## Dataset

The project uses reproducible synthetic e-commerce data.

| Dataset | Initial records |
|---------|----------------:|
| Customers | 100 |
| Products | 20 |
| Raw orders | 1012 |
| Duplicate orders | 10 |
| Invalid orders | 2 |
| Valid initial orders | 1000 |

Two incremental test batches simulate new orders and
updates to existing orders.

The expected final Silver and Gold order count is 1005.

## Repository Structure

| Notebook | Description |
|----------|-------------|
| 01_environment_setup | Environment and schema setup |
| 02_bronze_ingestion | Multi-format data ingestion |
| 03_silver_transformation | Data cleaning and validation |
| 04_gold_transformation | Facts, dimensions and KPIs |
| 05_incremental_loading | Initial incremental load demo |
| 06_scd_type2 | Historical customer dimension demo |
| 07_incremental_pipeline | Reusable incremental processing |
| 08_simulate_new_batch | Generate subsequent source changes |
| 09_pipeline_validation | Final pipeline validation |

## Workflow Orchestration

Databricks Jobs connects two dependent notebook tasks:

1. Incremental processing, validation and watermark update.
2. Gold layer refresh after successful incremental processing.

## Running the Project

Import the notebooks into a Databricks Free Edition workspace.

Run notebooks 01–04 in sequence for initial setup and full load.
Run notebook 05 for the first incremental batch, then refresh
the Gold layer using notebook 04.

Notebook 06 demonstrates SCD Type 2.
Notebook 08 generates a second source change batch.

Configure a Databricks Job to run notebook 07 followed by
notebook 04. Use notebook 09 to validate the results.

Do not rerun the initial overwrite-based ingestion notebooks
after incremental processing unless performing a full reset.

## Design Notes

- The datasets and source changes are synthetic.
- Gold currently uses a full refresh.
- SCD Type 2 is demonstrated separately from the fact table.
- Timestamp watermarks assume ordered source changes.
- The project runs on Databricks Free Edition without paid
  Azure infrastructure.

## Business Insights

- Daily order volumes
- Completed sales value
- Sales performance by city
- Top-performing products
- Completed and cancelled order counts

## Author

Rashmi Kondaparthi