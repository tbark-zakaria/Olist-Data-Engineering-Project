# Olist E-Commerce Data Engineering Project

## 1. Executive Summary

This project implements an end-to-end data engineering pipeline using Amazon Web Services (AWS) and the Brazilian Olist E-Commerce dataset.

The main objective is to transform raw e-commerce data into clean, structured, and analysis-ready datasets that support business reporting and decision-making.

The solution follows a three-layer data lake architecture: RAW, CLEAN, and CURATED.

Amazon S3 is used for data storage, AWS Glue and PySpark for data processing, AWS Glue Crawlers for metadata discovery, and Amazon Athena for SQL-based analysis and validation.

The CURATED layer contains six dimension tables and two fact tables, enabling analysis of sales, customers, products, sellers, payments, delivery performance, and customer satisfaction.

The project also implements an AWS Glue Workflow to automate the sequence of data cataloging and ETL processing.

Data quality, dimensional model integrity, financial measures, and business KPIs were validated using SQL queries. Following the latest ETL executions, all 18 reported post-execution KPI and row-count checks passed.

## 2. Project Objectives

The project aims to:

1. Build a scalable, cloud-based data lake using Amazon S3.
2. Ingest and catalog raw Olist CSV datasets.
3. Clean, standardize, and transform source data using AWS Glue PySpark jobs.
4. Store processed data as Snappy-compressed Parquet files.
5. Design a dimensional analytical model consisting of fact and dimension tables.
6. Validate data quality, keys, relationships, and financial aggregations.
7. Analyze e-commerce performance using Amazon Athena SQL queries.
8. Automate the processing pipeline using AWS Glue Workflows.
9. Document the architecture, data model, and validation results.

## 3. Technologies Used

| Technology | Purpose |
|---|---|
| Amazon S3 | Storage for RAW, CLEAN, and CURATED data |
| AWS Glue Crawlers | Metadata discovery and table cataloging |
| AWS Glue Data Catalog | Central metadata repository |
| AWS Glue ETL | Execution of PySpark transformation jobs |
| Python / PySpark | Data cleaning, transformation, and dimensional modeling |
| Amazon Athena | SQL querying, analytics, and validation |
| AWS Glue Workflows | Pipeline orchestration |
| Visual Studio Code | Local code organization and documentation |
| GitHub | Project version control and publication |

## 4. Dataset Overview

The project uses the Brazilian Olist E-Commerce dataset, comprising ten source datasets covering orders, customers, products, sellers, payments, order items, reviews, geolocation, product category translations, and Brazilian states.

These sources contain related information that can be integrated to create an analytical view of e-commerce operations.




## 5. System Architecture

The solution follows a three-layer data lake architecture on AWS.
Data is stored in Amazon S3, processed through AWS Glue PySpark jobs,
cataloged using AWS Glue Crawlers, and analyzed through Amazon Athena.

### 5.1 RAW Layer

The RAW layer preserves the original source CSV datasets in Amazon S3.

The `olist-raw-crawler-v2` crawler discovers and catalogs ten source
datasets in `olist_raw_v2_db`, using the `raw_` table prefix.

### 5.2 CLEAN Layer

The `olist-raw-to-clean-job` reads source data, performs cleaning and
standardization, and writes the processed datasets in Snappy-compressed
Parquet format to the CLEAN S3 layer.

The `olist-clean-crawler` catalogs ten cleaned datasets in
`olist_clean_db`, using the `clean_` table prefix.

### 5.3 CURATED Layer

The `olist-clean-to-curated-job` transforms cleaned datasets into a
dimensional analytical model containing six dimension tables and two
fact tables.

The results are stored in the CURATED S3 layer and cataloged by
`olist-curated-crawler` in `olist_curated_db`.

### 5.4 Analytics and Orchestration

Amazon Athena provides SQL access to the cataloged tables for validation
and business analysis.

An AWS Glue Workflow coordinates three crawlers and two PySpark ETL
jobs through five triggers.

### 5.5 Architecture Diagram
![Olist AWS Data Engineering Architecture](../architecture/olist_architecture.png)


The diagram summarizes the logical processing sequence from original
Olist CSV data to curated analytical tables and Athena queries.
  



## 6. ETL Pipeline and Data Processing

The project uses two AWS Glue PySpark ETL jobs to transform the
Olist datasets into structured, analysis-ready tables.

### 6.1 RAW to CLEAN ETL

**Job Name:** `olist-raw-to-clean-job`

The first ETL job reads the original datasets from the RAW layer
and processes them using PySpark.

The processing stage prepares the source datasets for downstream
analytical modeling by applying cleaning and standardization
logic and writing the results in a columnar storage format.

The job produces ten CLEAN datasets corresponding to the
original source tables:

- customers
- orders
- order_items
- payments
- reviews
- products
- sellers
- geolocation
- category_translation
- states

The transformed data is stored in Amazon S3 using
Snappy-compressed Parquet files.

The `olist-clean-crawler` then registers the processed
datasets in `olist_clean_db`, making them accessible through
Amazon Athena.

### 6.2 CLEAN to CURATED ETL

**Job Name:** `olist-clean-to-curated-job`

The second ETL job reads the cleaned datasets and creates
a dimensional analytical model.

It integrates related data sources and derives analytical
attributes and metrics for business reporting.

The job generates six dimensions:

- dim_category
- dim_customers
- dim_date
- dim_location
- dim_products
- dim_sellers

And two fact tables:

- fact_sales
- fact_payments

The CURATED datasets are written to Amazon S3 and
registered in `olist_curated_db` through the
`olist-curated-crawler`.

### 6.3 Derived Metrics

The CURATED transformation prepares several derived fields
for analytical queries.

| Derived Field | Description |
|---|---|
| date_key | Purchase date represented as YYYYMMDD |
| delivery_days | Number of days between purchase and actual delivery |
| delivery_delay_days | Difference between actual and estimated delivery dates |
| delivery_date_missing_flag | Identifies delivered orders with missing delivery dates |
| total_item_value | Product price plus freight value |
| order_count | Additive order indicator stored on the first order item |
| review_count | Number of reviews associated with an order, recorded once |
| review_score_sum | Sum of review scores associated with an order, recorded once |
| avg_review_score | Average review score for the order |
| is_first_order_item | Identifies the first item of an order |

### 6.4 Handling Missing Delivery Dates

The dataset contains eight delivered orders with missing
actual delivery dates.

The pipeline retains these records instead of removing
them or inventing delivery timestamps.

A missing-date flag identifies the affected orders,
while delivery duration and delay measures remain NULL
when the required dates are unavailable.

This approach preserves the original records and avoids
introducing artificial delivery performance values.

### 6.5 Processing and Storage

The ETL jobs use AWS Glue 5.0 and PySpark.

Snappy-compressed Parquet is used for the processed datasets,
supporting column-oriented storage and efficient SQL queries.

The RAW, CLEAN, and CURATED layers remain logically separated
within Amazon S3.

The resulting tables are made available through
AWS Glue Data Catalog and Amazon Athena.

### 6.6 ETL Execution Validation

Both ETL jobs completed successfully during the latest
manual execution.

Following these executions, additional validation was
performed using Athena:

- 10 out of 10 business KPI checks passed.
- 8 out of 8 CURATED table row-count checks passed.

These results support consistency of the tested measures
and record counts after execution.




## 7. Dimensional Data Model

The CURATED layer uses a dimensional data model designed for
analytical querying and business reporting.

The model consists of six dimension tables and two fact tables.
It supports sales, payment, customer, product, seller, category,
date, and geographical analysis.

### 7.1 Dimension Tables

| Dimension | Primary Key | Row Count | Purpose |
|---|---|---:|---|
| dim_customers | customer_id | 99,441 | Customer attributes and identity |
| dim_products | product_id | 32,951 | Product descriptions and attributes |
| dim_sellers | seller_id | 3,095 | Seller attributes |
| dim_category | category_key | 74 | Product category classification |
| dim_date | date_key | 774 | Calendar-based analysis |
| dim_location | location_key | 19,219 | Geographical information |

### 7.2 Fact Tables

| Fact Table | Grain | Primary Key | Row Count |
|---|---|---|---:|
| fact_sales | One row per order item | order_id + order_item_id | 112,650 |
| fact_payments | One row per payment record | order_id + payment_sequential | 103,886 |

The fact_sales table stores item-level measures, including
product price, freight value, quantity, and delivery metrics.

The fact_payments table stores payment-level information,
including payment methods, installments, and payment values.

### 7.3 Data Model Relationships

The fact_sales table references customer, product, seller,
date, category, and location dimensions.

The fact_payments table references customer, date,
and customer location dimensions.

Additional dimensional relationships include:

- dim_products to dim_category
- dim_customers to dim_location
- dim_sellers to dim_location

The model therefore includes relationships between dimensions
and is not a strictly denormalized star schema.

Primary and foreign keys are logical relationships checked
through validation queries rather than enforced constraints
in Amazon Athena.

### 7.4 Fact Table Grain and Double-Counting Prevention

The two fact tables have different levels of detail.

An order may contain multiple items and multiple payment
records. Directly joining fact_sales and fact_payments on
order_id can multiply records and produce incorrect totals.

To prevent this:

- Product sales are aggregated from fact_sales.
- Payment values are aggregated from fact_payments.
- Order counts use distinct order IDs or the additive order_count field.
- Review counts and review score sums are recorded only on the first order item.
- Shared dimension tables support consistent analytical filtering.

### 7.5 Dimensional Model Diagram

![Olist Dimensional Data Model](../architecture/olist_star_schema.png)


The diagram illustrates the logical relationships between
the two fact tables and six dimension tables.

Detailed table definitions, column data types, primary keys,
foreign keys, and business rules are documented in
`documentation/data_dictionary.md`.




## 8. Data Quality and Validation

Data validation was performed using Amazon Athena SQL queries
at different stages of the data engineering pipeline.

The validation process covers cleaned source data, dimensional
model integrity, financial reconciliation, and business KPIs.

### 8.1 CLEAN Layer Data Quality

The CLEAN layer was examined using several validation methods:

- Row-count verification across ten cleaned tables.
- Missing-value checks for selected important columns.
- Uniqueness checks for entity identifiers.
- Composite key checks for order items and payments.
- Referential integrity checks across related source tables.
- Business-rule validation for monetary values, review
  scores, delivery dates, and geographical coordinates.

The validation also identified eight delivered orders without
actual delivery dates. These records were retained and handled
using a missing-date indicator.

Some nullable fields, such as review comments and delivery
timestamps, are expected to contain missing values and should
not automatically be treated as processing failures.

### 8.2 CURATED Layer Model Validation

The dimensional model was validated using seven SQL queries
covering the following areas:

| Validation Area | Purpose |
|---|---|
| Row Counts | Verify the number of records in all eight curated tables |
| Primary Keys | Detect missing or duplicate dimensional and fact keys |
| Foreign Keys | Identify unmatched dimensional relationships |
| Financial Reconciliation | Compare cleaned and curated financial totals |
| Date and Delivery | Verify derived date keys and delivery metrics |
| Review Metrics | Detect duplicated or incorrect review measures |
| Business Joins | Ensure dimensional joins preserve key measures |

The dimensional model validation checked 13 foreign key
relationships and confirmed that the tested joins did not
change the expected sales and payment measures.

### 8.3 Financial Reconciliation

Financial aggregates were compared between the CLEAN and
CURATED layers.

| Metric | Validated Amount (BRL) |
|---|---:|
| Product Sales | 13,591,643.70 |
| Freight Value | 2,251,909.54 |
| Sales Including Freight | 15,843,553.24 |
| Payment Value | 16,008,872.12 |

The financial reconciliation queries reported matching
totals between the corresponding CLEAN and CURATED datasets.

Product sales and payment values represent different measures
and are not expected to be identical.

### 8.4 Final Business KPI Validation

A final SQL validation compared 16 business KPIs against
previously established expected values.

The tested metrics included:

- Sales fact row count
- Orders with items
- Unique customers
- Total item quantity
- Product sales
- Freight value
- Sales including freight
- Review count and review score sum
- Payment transaction count and value
- Delivered and non-delivered orders
- Missing delivery dates
- On-time and late orders

The final validation previously returned 16 PASS results.

### 8.5 Post-Execution Validation

Following the latest individual ETL job executions, two
additional validation queries were executed in Amazon Athena.

| Validation Test | Passed | Total | Result |
|---|---:|---:|---|
| Business KPI Validation | 10 | 10 | PASS |
| Curated Table Row Counts | 8 | 8 | PASS |
| Total | 18 | 18 | PASS |

The tests confirmed that the selected business measures
and curated table counts matched the previously validated
expected values.

These checks do not demonstrate complete row-by-row
equivalence or replace a full regression test.

### 8.6 Validation SQL Files

The validation queries are organized in the following files:

- `sql/01_data_quality.sql`
- `sql/02_model_validation.sql`
- `sql/04_final_kpi_validation.sql`
- `sql/05_post_automation_validation.sql`

This separation supports repeatable validation and makes
the SQL checks easier to inspect and maintain.




## 9. Business Analytics and Key Findings

Amazon Athena was used to execute SQL analytics against
the CURATED dimensional model.

The analysis covered sales performance, monthly trends,
customer segmentation, product categories, seller performance,
geographical distribution, payments, delivery performance,
and customer satisfaction.

### 9.1 Overall Business Performance

| KPI | Result |
|---|---:|
| Product Sales | BRL 13,591,643.70 |
| Freight Value | BRL 2,251,909.54 |
| Sales Including Freight | BRL 15,843,553.24 |
| Total Payment Value | BRL 16,008,872.12 |
| Orders With Items | 98,666 |
| Unique Customers | 95,420 |
| Items Sold | 112,650 |
| Average Order Value | BRL 137.75 |
| Orders With Reviews | 98,465 |
| Average Review Score | 4.10 / 5 |

The average order value is calculated using product sales
excluding freight.

The values represent the available historical dataset,
not current business performance.

### 9.2 Monthly Sales Performance

Monthly sales analysis was performed using purchase dates.

November 2017 recorded the highest product sales in the
available monthly analysis:

| Metric | November 2017 |
|---|---:|
| Product Sales | BRL 1,010,271.37 |
| Orders | 7,451 |
| Items Sold | 8,665 |
| Monthly Growth | Approximately 52.1% |

The dataset covers an incomplete historical period, and
months with limited observations may distort growth rates.

Monthly growth is calculated relative to the previous
available month in the query results.

### 9.3 Customer Segmentation

Customers were grouped based on the number of distinct
orders associated with each customer_unique_id.

| Segment | Customers | Share | Orders |
|---|---:|---:|---:|
| One-time Customers | 92,507 | 96.95% | 92,507 |
| Returning Customers | 2,894 | 3.03% | 6,038 |
| Loyal Customers | 19 | 0.02% | 121 |

One-time customers represented the overwhelming majority
of customers in the dataset.

Returning and loyal customers placed multiple orders,
but together accounted for a relatively small share
of unique customers.

These segments reflect purchasing behavior observed
within the dataset, not the complete customer lifetime.

### 9.4 Top Product Categories

The highest-performing product categories by product sales
included:

| Category | Product Sales (BRL) |
|---|---:|
| health_beauty | 1,258,681.34 |
| watches_gifts | 1,205,005.68 |
| bed_bath_table | 1,036,988.68 |
| sports_leisure | 988,048.97 |
| computers_accessories | 911,954.32 |

Health and beauty was the leading category by product sales.

Category rankings use product prices excluding freight,
and they are based on orders represented in fact_sales.

### 9.5 Seller Performance

Seller performance was evaluated using product sales,
order counts, item quantities, and average order value.

The highest-ranked seller in the analysis recorded
BRL 229,472.63 in product sales and was located in
Guariba, São Paulo.

The analysis also showed a strong representation of
São Paulo-based sellers among the leading sellers.

Seller performance should not be interpreted as profit
because operating costs and seller expenses were not
included.

### 9.6 Geographical Sales Distribution

Sales were grouped by customer state.

| State | Product Sales (BRL) | Share |
|---|---:|---:|
| São Paulo (SP) | 5,202,955.05 | 38.28% |
| Rio de Janeiro (RJ) | 1,824,092.67 | 13.42% |
| Minas Gerais (MG) | 1,585,308.03 | 11.66% |

Together, these three states represented approximately
63.36% of product sales.

These results measure absolute sales and are not
normalized by state population or customer population.

### 9.7 Delivery Performance

Delivery analysis was performed at the order level
using the first order item to avoid double-counting.

| Delivery Metric | Result |
|---|---:|
| Orders With Items | 98,666 |
| Delivered Orders | 96,478 |
| Non-Delivered Orders | 2,188 |
| Delivered Orders Missing Actual Delivery Date | 8 |
| Average Delivery Duration | 12.50 days |
| On-Time Orders | 89,936 |
| Late Orders | 6,534 |
| On-Time Delivery Rate | 93.23% |
| Late Delivery Rate | 6.77% |
| Average Delay Among Late Orders | 10.62 days |

On-time and late delivery percentages exclude delivered
orders without a calculable delivery delay.

A negative delivery delay indicates early delivery,
while a positive value indicates late delivery.

### 9.8 Payment Methods

Payment analysis was performed using the fact_payments
table to preserve payment-level granularity.

| Payment Method | Total Value (BRL) | Share |
|---|---:|---:|
| Credit Card | 12,542,084.19 | 78.34% |
| Boleto | 2,869,361.27 | 17.92% |
| Voucher | 379,436.87 | 2.37% |
| Debit Card | 217,989.79 | 1.36% |

Credit cards accounted for the largest share of total
payment value.

The source data also contains a small number of
not_defined payment records with zero payment value.

### 9.9 Customer Satisfaction and Delivery

Customer satisfaction analysis compared review scores
across delivery performance groups.

| Delivery Group | Average Review Score |
|---|---:|
| On-Time Delivery | 4.29 |
| Late Delivery | 2.27 |
| Non-Delivered | 1.76 |
| Unknown Delivery | 4.50 |

The results show an association between delivery
performance and review scores.

On-time orders had substantially higher average review
scores than late or non-delivered orders.

This is an observed association and does not establish
that delivery performance alone caused the differences
in customer satisfaction.

### 9.10 Summary of Business Findings

The analysis identified several important patterns:

1. Product sales were concentrated in a limited number
   of leading categories and Brazilian states.
2. Most observed customers placed only one order.
3. Credit cards dominated payment value.
4. Most delivered orders with available dates arrived
   on or before their estimated delivery dates.
5. Late and non-delivered orders were associated with
   lower customer review scores.

The analytical queries are available in:

`sql/03_business_analytics.sql`




## 10. Workflow Automation and Troubleshooting

### 10.1 AWS Glue Workflow

An AWS Glue Workflow was implemented to orchestrate
the data engineering pipeline.

**Workflow Name:** `olist-data-engineering-workflow`

The workflow consists of:

- Three AWS Glue Crawlers.
- Two PySpark ETL Jobs.
- Five workflow triggers.

### 10.2 Workflow Execution Sequence

| Step | Component | Purpose |
|---|---|---|
| 1 | olist-start-trigger | Initiate the workflow |
| 2 | olist-raw-crawler-v2 | Catalog RAW datasets |
| 3 | olist-raw-to-clean-trigger | Trigger the first ETL job |
| 4 | olist-raw-to-clean-job | Clean and transform source data |
| 5 | olist-clean-crawler-trigger | Trigger CLEAN metadata discovery |
| 6 | olist-clean-crawler | Catalog CLEAN datasets |
| 7 | olist-clean-to-curated-trigger | Trigger the second ETL job |
| 8 | olist-clean-to-curated-job | Build the dimensional model |
| 9 | olist-curated-crawler-trigger | Trigger CURATED metadata discovery |
| 10 | olist-curated-crawler | Catalog the analytical tables |

The workflow uses an on-demand start trigger and
conditional triggers that depend on the successful
completion of preceding components.

This orchestration helps maintain the correct
execution order and reduces manual intervention.

### 10.3 Workflow Diagram

![AWS Glue Workflow](../screenshots/08_Workflow_Automation/01_workflow_structure.png)

### 10.4 IAM and Access Management

AWS Identity and Access Management (IAM) was used
to control access to project resources.

Two dedicated IAM roles were used:

- AWSGlueServiceRole-OlistCrawler
- AWSGlueServiceRole-OlistETL

A custom policy named OlistETLS3AccessPolicy was
configured to support the ETL processing requirements.

The policy provides project-specific S3 permissions,
including access to source data and permission to
write processed datasets.

The roles use a trust relationship that allows
the AWS Glue service to assume them.

### 10.5 Execution Failure and Root Cause

During the initial workflow execution, the
RAW to CLEAN ETL job failed because of an
Amazon S3 permission issue.

**Error Type:** AccessDenied (HTTP 403)

**Denied Action:** s3:PutObject

The IAM policy permitted writing objects inside
the CLEAN and CURATED prefixes.

However, the ETL process also attempted to create
a folder marker object named clean_$folder$.

This object was not covered by the existing
resource permissions.

As a result, the ETL job failed and the dependent
downstream components did not execute.

### 10.6 Problem Resolution

The custom IAM policy was updated to include
permissions for the following folder marker objects:

- clean_$folder$
- curated_$folder$

The correction retained project-specific resource
restrictions rather than granting unrestricted
Amazon S3 access.

After updating the IAM policy, the workflow was
resumed from the failed component.

The remaining ETL jobs and crawlers completed
successfully.

### 10.7 Workflow Recovery Results

| Component | Final Status |
|---|---|
| RAW Crawler | Succeeded |
| RAW to CLEAN ETL Job | Succeeded |
| CLEAN Crawler | Succeeded |
| CLEAN to CURATED ETL Job | Succeeded |
| CURATED Crawler | Succeeded |

The successful recovery demonstrated that the
pipeline could continue after resolving the
identified permissions issue.

The recovery did not constitute a new execution
of every workflow component from the beginning.

### 10.8 Post-Automation Validation

Following workflow recovery, additional SQL checks
were performed using Amazon Athena.

| Validation Area | Result |
|---|---|
| Curated Table Row Counts | 8/8 PASS |
| Business KPI Validation | 10/10 PASS |
| Total | 18/18 PASS |

The validation results confirmed that the tested
record counts and business measures matched
the previously established expected values.

### 10.9 Benefits of Workflow Automation

The implemented workflow provides several benefits:

- Reduced manual execution steps.
- Controlled processing dependencies.
- Repeatable pipeline execution.
- Centralized execution monitoring.
- Failure identification and recovery.
- Improved operational maintainability.

The current workflow is initiated on demand.
Scheduled execution and automated failure
notifications remain potential future improvements.




## 11. Project Limitations

Although the project successfully implements a cloud-based
data engineering pipeline, several limitations should
be considered.

- The dataset contains historical e-commerce records
  and does not represent real-time business activity.

- Some source records contain missing values, including
  eight delivered orders without actual delivery dates.

- Product sales include multiple order statuses and
  do not necessarily represent realized revenue.

- The current pipeline uses batch processing rather
  than real-time data streaming.

- The AWS Glue Workflow is initiated on demand
  rather than through scheduled execution.

- The validation process covers selected data quality
  rules, relationships, row counts, and business measures,
  but does not guarantee complete row-by-row consistency.

- Workflow recovery was successfully performed,
  but a separate full workflow execution after the
  correction was not performed.

- Business analysis was conducted using SQL queries
  rather than an interactive business intelligence dashboard.

## 12. Future Improvements

The project could be extended through the following
improvements:

- Implement incremental data processing.
- Schedule automatic workflow execution.
- Configure automated failure notifications.
- Expand automated data quality testing.
- Implement detailed logging and monitoring.
- Optimize AWS resource usage and processing costs.
- Introduce infrastructure as code.
- Implement CI/CD for ETL scripts and SQL validation.
- Develop interactive business intelligence dashboards.
- Extend the pipeline to support additional data sources.

These improvements are proposed extensions and are
not part of the current implementation.

## 13. Conclusion

The Olist E-Commerce Data Engineering Project
demonstrates the implementation of an end-to-end
cloud-based data engineering solution using AWS.

The project successfully integrates data ingestion,
cloud storage, data cleaning, ETL processing,
dimensional modeling, SQL analytics, data validation,
and workflow orchestration.

Ten source datasets were processed through a
three-layer data lake architecture consisting of
RAW, CLEAN, and CURATED layers.

The final analytical model contains six dimension
tables and two fact tables, including 112,650 sales
records and 103,886 payment records.

Business analysis provided insights into sales
performance, customer behavior, product categories,
seller performance, geographical distribution,
payment methods, delivery performance, and customer
satisfaction.

The project also demonstrated practical troubleshooting
through the identification and resolution of an
Amazon S3 permissions issue during workflow execution.

The latest reported post-execution validation returned
18 successful checks out of 18.

Overall, the project provides a structured foundation
for reliable and maintainable e-commerce analytics
using cloud-based data engineering technologies.

## 14. References

1. Olist Brazilian E-Commerce Public Dataset
   https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce

2. Amazon S3 Documentation
   https://docs.aws.amazon.com/s3/

3. AWS Glue Documentation
   https://docs.aws.amazon.com/glue/

4. Amazon Athena Documentation
   https://docs.aws.amazon.com/athena/

5. AWS Identity and Access Management Documentation
   https://docs.aws.amazon.com/iam/

6. Apache Spark Documentation
   https://spark.apache.org/docs/latest/

7. Apache Parquet Documentation
   https://parquet.apache.org/docs/

8. Mermaid Documentation
   https://mermaid.js.org/
