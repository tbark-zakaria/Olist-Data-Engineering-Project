
# Olist E-Commerce Data Engineering Project

## End-to-End AWS Data Engineering Pipeline

A cloud-based data engineering project that transforms
historical Brazilian e-commerce data into clean,
structured, and analysis-ready datasets using
Amazon Web Services (AWS).

The project covers data ingestion, ETL processing,
dimensional modeling, data validation, business
analytics, and workflow orchestration.

---

## 1. Project Overview

The project uses the Brazilian Olist E-Commerce
dataset to build an end-to-end data pipeline.

The source data consists of multiple related CSV
files containing information about customers,
orders, products, sellers, payments, reviews,
geographical locations, and product categories.

The solution transforms this data into an
analytical model that supports business reporting
and SQL-based analysis.

### Main Objectives

- Build a cloud-based data lake using Amazon S3.
- Process and standardize source datasets.
- Implement ETL pipelines using AWS Glue and PySpark.
- Create fact and dimension tables.
- Validate data quality and analytical consistency.
- Perform SQL analytics using Amazon Athena.
- Orchestrate pipeline execution with AWS Glue Workflows.

---

## 2. Technology Stack

| Technology | Purpose |
|---|---|
| Amazon S3 | Cloud data storage |
| AWS Glue Crawlers | Metadata discovery |
| AWS Glue Data Catalog | Table metadata management |
| AWS Glue ETL | Data processing |
| Python / PySpark | Data transformation |
| Amazon Athena | SQL analytics and validation |
| AWS Glue Workflows | Pipeline orchestration |
| Parquet / Snappy | Optimized analytical storage |
| GitHub | Source code and documentation management |

---

## 3. System Architecture

The project follows a three-layer data lake
architecture.

**RAW Layer**
- Stores the original source datasets.
- Preserves the source data for reprocessing.
- Cataloged using AWS Glue Crawler.

**CLEAN Layer**
- Contains cleaned and standardized datasets.
- Uses Snappy-compressed Parquet files.
- Provides prepared data for downstream modeling.

**CURATED Layer**
- Contains analysis-ready fact and dimension tables.
- Supports analytical SQL queries through Athena.

### Architecture Diagram

![AWS Data Engineering Architecture](architecture/olist_architecture.svg)

### Data Flow

Source CSV Files
→ Amazon S3 RAW
→ AWS Glue RAW Crawler
→ RAW-to-CLEAN PySpark ETL
→ Amazon S3 CLEAN
→ AWS Glue CLEAN Crawler
→ CLEAN-to-CURATED PySpark ETL
→ Amazon S3 CURATED
→ AWS Glue CURATED Crawler
→ Amazon Athena

AWS Glue Workflow coordinates the processing stages.

---

## 4. Dataset

The project processes ten datasets:

1. Customers
2. Orders
3. Order Items
4. Payments
5. Reviews
6. Products
7. Sellers
8. Geolocation
9. Category Translation
10. Brazilian States

The e-commerce source data comes from the
Brazilian Olist public dataset.

Dataset:
https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce

The Brazilian states reference data is maintained
as an additional project input.

Raw data files are not included in this repository.

---

## 5. ETL Pipeline

Two AWS Glue PySpark jobs were implemented.

### Job 1: RAW to CLEAN

`olist-raw-to-clean-job`

Responsibilities:
- Read RAW source datasets.
- Apply cleaning and standardization logic.
- Prepare datasets for downstream processing.
- Write Snappy-compressed Parquet files.

Script:
`etl/raw_to_clean.py`

### Job 2: CLEAN to CURATED

`olist-clean-to-curated-job`

Responsibilities:
- Integrate cleaned datasets.
- Build dimension and fact tables.
- Calculate analytical attributes and measures.
- Write the final analytical datasets.

Script:
`etl/clean_to_curated.py`

Both ETL jobs use AWS Glue 5.0 and PySpark.

---

## 6. Dimensional Data Model

The CURATED layer contains eight analytical tables.

### Dimension Tables

| Table | Records |
|---|---:|
| dim_customers | 99,441 |
| dim_products | 32,951 |
| dim_sellers | 3,095 |
| dim_category | 74 |
| dim_date | 774 |
| dim_location | 19,219 |

### Fact Tables

| Table | Records |
|---|---:|
| fact_sales | 112,650 |
| fact_payments | 103,886 |

The `fact_sales` table stores one row per order item.

The `fact_payments` table stores one row per payment
record.

Sales and payments are aggregated separately to
avoid double counting when orders have multiple
items or payments.

The model includes relationships between dimensions
and is not a strictly denormalized star schema.

### Dimensional Model Diagram

![Dimensional Data Model](architecture/olist_star_schema.svg)

Detailed definitions are available in:

`documentation/data_dictionary.md`

---

## 7. Data Quality and Validation

Data quality was evaluated using Amazon Athena
SQL queries.

Validation areas include:

- Row counts
- Primary key uniqueness
- Foreign key relationships
- Financial reconciliation
- Date and delivery calculations
- Review metrics
- Analytical join consistency
- Business KPI validation

### Validation Results

| Validation | Result |
|---|---|
| Final KPI Validation | 16/16 PASS |
| Post-Execution KPI Checks | 10/10 PASS |
| Post-Execution Table Count Checks | 8/8 PASS |
| Latest Post-Execution Total | 18/18 PASS |

These results validate the tested measures and row
counts, not complete row-by-row equivalence.

SQL validation files are available in the `sql/`
directory.

---

## 8. Business Analytics

The project uses Amazon Athena to analyze
historical e-commerce performance.

### Key Performance Indicators

| Metric | Result |
|---|---:|
| Product Sales | BRL 13,591,643.70 |
| Freight Value | BRL 2,251,909.54 |
| Sales Including Freight | BRL 15,843,553.24 |
| Total Payment Value | BRL 16,008,872.12 |
| Orders With Items | 98,666 |
| Unique Customers | 95,420 |
| Items Sold | 112,650 |
| Average Order Value | BRL 137.75 |
| Average Review Score | 4.10 / 5 |
| On-Time Delivery Rate | 93.23% |

### Main Business Findings

- Health and beauty was the leading product
  category by product sales.
- November 2017 had the highest monthly product
  sales in the analyzed historical data.
- Most observed customers placed only one order.
- Credit cards accounted for the largest share
  of payment value.
- Late deliveries were associated with lower
  customer review scores.

Product sales do not necessarily represent
realized revenue or net profit.

Business analytics queries are available in:

`sql/03_business_analytics.sql`

---

## 9. Workflow Automation

An AWS Glue Workflow was implemented to coordinate
the data engineering pipeline.

Workflow name:

`olist-data-engineering-workflow`

### Workflow Components

- 3 AWS Glue Crawlers
- 2 AWS Glue ETL Jobs
- 5 Workflow Triggers

### Troubleshooting

During the initial workflow execution, the
RAW-to-CLEAN ETL job encountered an S3
AccessDenied (HTTP 403) error.

The issue was caused by missing IAM permissions
for an S3 folder marker object.

The project-specific IAM policy was updated,
and the workflow was resumed from the failed
component.

The remaining processing components completed
successfully.

The workflow is currently initiated on demand.

See supporting evidence in:

`screenshots/08_Workflow_Automation/`

---

## 10. Repository Structure

```text
Olist-Data-Engineering-Project/
|
|-- architecture/
|   |-- olist_architecture.svg
|   |-- olist_architecture.mmd
|   |-- olist_star_schema.svg
|   `-- olist_star_schema.mmd
|
|-- etl/
|   |-- raw_to_clean.py
|   `-- clean_to_curated.py
|
|-- sql/
|   |-- 01_data_quality.sql
|   |-- 02_model_validation.sql
|   |-- 03_business_analytics.sql
|   |-- 04_final_kpi_validation.sql
|   `-- 05_post_automation_validation.sql
|
|-- screenshots/
|   |-- 01_S3/
|   |-- 02_IAM/
|   |-- 03_Glue_Crawlers/
|   |-- 04_ETL_Jobs/
|   |-- 05_Data_Quality/
|   |-- 06_Data_Modeling/
|   |-- 07_Business_Analytics/
|   `-- 08_Workflow_Automation/
|
|-- documentation/
|   |-- data_dictionary.md
|   `-- final_project_report.md
|
|-- README.md
`-- .gitignore
```

---

## 11. Execution Overview

The pipeline was implemented and executed on AWS.

To reproduce the workflow, an AWS environment
with the required Glue, S3, IAM, and Athena
resources must be configured.

The ETL source files are provided for reference
and adaptation, rather than as a one-command
deployment package.

Before running a script:

1. Configure the AWS environment and permissions.
2. Prepare the required S3 data lake structure.
3. Supply the correct project S3 bucket name.
4. Configure the script and Glue job parameters.
5. Create the required Glue Data Catalog metadata.
6. Execute the ETL jobs in dependency order.
7. Run validation SQL queries in Amazon Athena.

The local ETL scripts reference the environment
variable `OLIST_S3_BUCKET` for the bucket name.

The existing AWS Glue deployment may use
different job-level configuration.

---

## 12. Project Limitations

- Historical data rather than real-time ingestion.
- Batch-based ETL processing.
- On-demand workflow execution.
- Some source records contain missing values.
- Validation covers selected checks and metrics.
- No interactive BI dashboard was implemented.
- A full fresh workflow rerun after the IAM
  correction was not performed.

---

## 13. Future Improvements

Potential future enhancements include:

- Incremental ETL processing
- Scheduled workflow execution
- Automated monitoring and notifications
- Expanded automated data validation
- CI/CD integration
- Infrastructure as Code
- Interactive business dashboards

These are proposed improvements, not features
implemented in the current version.

---

## 14. Documentation

Additional project documentation:

- [Final Project Report](documentation/final_project_report.md)
- [Data Dictionary](documentation/data_dictionary.md)

Supporting execution evidence is available in
the `screenshots/` directory.

---

## 15. References

- [Olist Brazilian E-Commerce Dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce)
- [Amazon S3 Documentation](https://docs.aws.amazon.com/s3/)
- [AWS Glue Documentation](https://docs.aws.amazon.com/glue/)
- [Amazon Athena Documentation](https://docs.aws.amazon.com/athena/)
- [Apache Spark Documentation](https://spark.apache.org/docs/latest/)
- [Apache Parquet Documentation](https://parquet.apache.org/docs/)
