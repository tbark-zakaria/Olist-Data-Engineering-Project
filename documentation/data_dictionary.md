
# Olist Data Engineering — Data Dictionary

## 1. Project Overview

This data dictionary documents the datasets, table schemas,
keys, relationships, and business rules used in the
Olist E-Commerce Data Engineering Project.

### Technology Stack
- Amazon S3
- AWS Glue Crawlers
- AWS Glue ETL (PySpark)
- AWS Glue Data Catalog
- Amazon Athena
- AWS Glue Workflows

### Data Lake Layers

| Layer | Database | Description |
|---|---|---|
| RAW | olist_raw_v2_db | Original CSV datasets |
| CLEAN | olist_clean_db | Cleaned Parquet datasets |
| CURATED | olist_curated_db | Analytical fact and dimension tables |

### Curated Data Model

The curated layer contains six dimension tables
and two fact tables.

**Dimensions**
- dim_category
- dim_customers
- dim_date
- dim_location
- dim_products
- dim_sellers

**Facts**
- fact_sales
- fact_payments



## 2. Table Inventory

### CLEAN Layer Tables

| Table Name | Row Count |
|---|---:|
| clean_customers | 99,441 |
| clean_orders | 99,441 |
| clean_order_items | 112,650 |
| clean_payments | 103,886 |
| clean_reviews | 99,224 |
| clean_products | 32,951 |
| clean_sellers | 3,095 |
| clean_geolocation | 738,332 |
| clean_category_translation | 71 |
| clean_states | 27 |

### CURATED Layer Tables

| Table Name | Row Count | Table Type |
|---|---:|---|
| dim_category | 74 | Dimension |
| dim_customers | 99,441 | Dimension |
| dim_date | 774 | Dimension |
| dim_location | 19,219 | Dimension |
| dim_products | 32,951 | Dimension |
| dim_sellers | 3,095 | Dimension |
| fact_payments | 103,886 | Fact |
| fact_sales | 112,650 | Fact |

**Note:** Row counts represent the validated project dataset
and are not dynamically updated.



## 3. Curated Table Schemas

### 3.1 fact_sales

**Table Type:** Fact Table  
**Database:** olist_curated_db  
**Grain:** One row per order item  
**Primary Key:** (order_id, order_item_id)  
**Row Count:** 112,650

| Column | Athena Data Type | Description |
|---|---|---|
| order_id | string | Identifier of the customer order |
| seller_id | string | Seller associated with the order item |
| product_id | string | Product associated with the order item |
| order_item_id | int | Item sequence number within the order |
| shipping_limit_date | timestamp | Seller shipping deadline |
| price | decimal(12,2) | Product item price in BRL |
| freight_value | decimal(12,2) | Shipping cost for the order item in BRL |
| customer_id | string | Customer identifier |
| order_status | string | Current order status in source data |
| order_purchase_timestamp | timestamp | Time when the order was placed |
| order_approved_at | timestamp | Time when the order was approved |
| order_delivered_carrier_date | timestamp | Time when the carrier received the order |
| order_delivered_customer_date | timestamp | Actual customer delivery timestamp |
| order_estimated_delivery_date | timestamp | Estimated delivery timestamp |
| date_key | int | Purchase date represented as YYYYMMDD |
| delivery_days | int | Days from purchase to delivery |
| delivery_delay_days | int | Actual delivery date minus estimated date, in days |
| delivery_date_missing_flag | int | 1 when a delivered order has no delivery date; otherwise 0 |
| customer_location_key | string | Reference to customer location dimension |
| category_key | string | Reference to product category dimension |
| seller_location_key | string | Reference to seller location dimension |
| avg_review_score | double | Average review score associated with the order |
| review_count | bigint | Additive review count recorded on the first order item |
| review_score_sum | bigint | Additive review score total recorded on the first order item |
| quantity | int | Item quantity |
| total_item_value | decimal(14,2) | Item price plus freight value |
| is_first_order_item | boolean | Identifies the first order item |
| order_count | int | 1 for the first order item; otherwise 0 |

**Business Rules:**
- Product sales are calculated using SUM(price).
- Sales including freight are calculated using SUM(total_item_value).
- Order counts are calculated using SUM(order_count) or COUNT(DISTINCT order_id).
- Review counts and review score sums are stored only on the first order item to avoid double-counting.
- Delivery metrics are calculated for delivered orders when the required dates are available.
- Negative delivery_delay_days values indicate early delivery.
- The table includes multiple order statuses; product sales are not restricted to delivered orders.



### 3.2 fact_payments

**Table Type:** Fact Table  
**Database:** olist_curated_db  
**Grain:** One row per order payment record  
**Primary Key:** (order_id, payment_sequential)  
**Row Count:** 103,886


| Column | Athena Data Type | Description |
|---|---|---|
| order_id | string | Identifier of the associated order |
| payment_sequential | int | Payment sequence number within the order |
| payment_type | string | Payment method, such as credit card, boleto, voucher, or debit card |
| payment_installments | int | Number of payment installments |
| payment_value | decimal(12,2) | Amount paid in BRL |
| customer_id | string | Customer associated with the order |
| customer_location_key | string | Reference to the customer's location dimension |
| date_key | int | Purchase date key in YYYYMMDD format |
| order_status | string | Status of the associated order |


**Foreign Keys:**
- customer_id references dim_customers.customer_id
- date_key references dim_date.date_key
- customer_location_key references dim_location.location_key

**Business Rules:**
- Total payment value is calculated using SUM(payment_value).
- Payment transactions are counted using COUNT(*).
- One order may have multiple payment records.
- fact_payments and fact_sales have different grains.
- Directly joining both fact tables on order_id may duplicate monetary values.
- Payment totals should be aggregated separately from item-level sales totals.



### 3.3 dim_customers

**Table Type:** Dimension Table  
**Database:** olist_curated_db  
**Grain:** One row per customer_id  
**Primary Key:** customer_id  
**Row Count:** 99,441


| Column | Athena Data Type | Description |
|---|---|---|
| customer_id | string | Unique customer record identifier used to link orders and facts |
| customer_unique_id | string | Identifier used to recognize the same customer across multiple orders |
| customer_zip_code_prefix | string | Customer postal code prefix |
| customer_city | string | Customer city |
| customer_state | string | Brazilian state abbreviation |
| customer_location_key | string | Foreign key referencing dim_location.location_key |


**Relationships:**
- dim_customers.customer_id is referenced by fact_sales.customer_id.
- dim_customers.customer_id is referenced by fact_payments.customer_id.
- dim_customers.customer_location_key references dim_location.location_key.

**Business Rules:**
- customer_id identifies individual customer records.
- customer_unique_id is used to measure distinct customers and repeat purchasing behavior.
- Multiple customer_id values may belong to the same customer_unique_id.



### 3.4 dim_products

**Table Type:** Dimension Table  
**Database:** olist_curated_db  
**Grain:** One row per product_id  
**Primary Key:** product_id  
**Row Count:** 32,951

| Column | Athena Data Type | Description |
|---|---|---|
| product_category_name | string | Original product category name in Portuguese |
| product_id | string | Unique identifier of the product |
| product_name_lenght | int | Length of the product name |
| product_description_lenght | int | Length of the product description |
| product_photos_qty | int | Number of product photos |
| product_weight_g | int | Product weight in grams |
| product_length_cm | int | Product length in centimeters |
| product_height_cm | int | Product height in centimeters |
| product_width_cm | int | Product width in centimeters |
| product_category_name_english | string | Translated product category name |
| category_key | string | Reference to the product category dimension |

**Relationships:**
- dim_products.product_id is referenced by fact_sales.product_id.
- dim_products.category_key references dim_category.category_key.

**Business Rules:**
- Each product_id identifies one product record.
- Product dimensions and weight describe physical product attributes.
- Product categories can be analyzed using the English translation when available.
- The column names product_name_lenght and product_description_lenght preserve the original Olist dataset spelling.



### 3.5 dim_sellers

**Table Type:** Dimension Table  
**Database:** olist_curated_db  
**Grain:** One row per seller_id  
**Primary Key:** seller_id  
**Row Count:** 3,095

| Column | Athena Data Type | Description |
|---|---|---|
| seller_id | string | Unique identifier of the seller |
| seller_zip_code_prefix | string | Seller postal code prefix |
| seller_city | string | City where the seller is located |
| seller_state | string | Brazilian state code of the seller |
| seller_location_key | string | Reference to the seller's location dimension |

**Relationships:**
- dim_sellers.seller_id is referenced by fact_sales.seller_id.
- dim_sellers.seller_location_key references dim_location.location_key.

**Business Rules:**
- Each seller_id identifies one seller record.
- Seller location attributes support geographical sales analysis.
- Multiple sellers may share the same location.



### 3.6 dim_category

**Table Type:** Dimension Table  
**Database:** olist_curated_db  
**Grain:** One row per category_key  
**Primary Key:** category_key  
**Row Count:** 74

| Column | Athena Data Type | Description |
|---|---|---|
| product_category_name | string | Original product category name in Portuguese |
| product_category_name_english | string | English translation of the product category, when available |
| category_key | string | Unique identifier used to link product categories |

**Relationships:**
- dim_category.category_key is referenced by fact_sales.category_key.
- dim_category.category_key is referenced by dim_products.category_key.

**Business Rules:**
- Each category_key identifies one category record.
- English category names are used for readable business reports when available.
- Products sharing the same category_key belong to the same category.
- Missing English translations may be displayed using the original category name.



### 3.7 dim_date

**Table Type:** Dimension Table  
**Database:** olist_curated_db  
**Grain:** One row per calendar date  
**Primary Key:** date_key  
**Row Count:** 774

| Column | Athena Data Type | Description |
|---|---|---|
| full_date | date | Complete calendar date |
| date_key | int | Unique date identifier in YYYYMMDD format |
| year | int | Calendar year |
| quarter | int | Calendar quarter (1–4) |
| month | int | Month number (1–12) |
| month_name | string | Name of the month |
| day | int | Day of the month |
| day_name | string | Name of the weekday |
| day_of_week | int | Numeric representation of the weekday |
| is_weekend | boolean | Indicates whether the date falls on a weekend |

**Relationships:**
- dim_date.date_key is referenced by fact_sales.date_key.
- dim_date.date_key is referenced by fact_payments.date_key.

**Business Rules:**
- Each date_key represents one calendar date.
- The date_key uses the YYYYMMDD format.
- Date attributes support daily, monthly, quarterly, and yearly analysis.
- is_weekend identifies weekend dates.
- The fact tables use date_key for purchase-date analysis.



### 3.8 dim_location

**Table Type:** Dimension Table  
**Database:** olist_curated_db  
**Grain:** One row per location_key  
**Primary Key:** location_key  
**Row Count:** 19,219

| Column | Athena Data Type | Description |
|---|---|---|
| state_code | string | Brazilian state abbreviation |
| zip_code_prefix | string | Postal code prefix identifying the location |
| latitude | double | Geographic latitude |
| longitude | double | Geographic longitude |
| geolocation_point_count | bigint | Number of source geolocation records associated with the location |
| state_name | string | Full name of the Brazilian state |
| region_code | string | Geographic region code |
| location_key | string | Unique location identifier |

**Relationships:**
- dim_location.location_key is referenced by fact_sales.customer_location_key.
- dim_location.location_key is referenced by fact_sales.seller_location_key.
- dim_location.location_key is referenced by fact_payments.customer_location_key.
- dim_location.location_key is referenced by dim_customers.customer_location_key.
- dim_location.location_key is referenced by dim_sellers.seller_location_key.

**Business Rules:**
- Each location_key represents one location record.
- Locations are identified using geographical attributes such as state and postal code prefix.
- Latitude and longitude support geographical analysis.
- The same location dimension is reused for customer and seller locations.
- Multiple customers or sellers may reference the same location.



## 4. Data Model Relationships

The curated layer uses a dimensional data model with two fact
tables and six shared or related dimensions.

### 4.1 Fact Table Grain

| Fact Table | Grain | Composite Primary Key |
|---|---|---|
| fact_sales | One row per order item | order_id, order_item_id |
| fact_payments | One row per payment record | order_id, payment_sequential |

Primary and foreign keys are logical relationships validated
through SQL queries. They are not enforced database constraints.

### 4.2 Foreign Key Relationships

| Source Table | Foreign Key | Referenced Table | Referenced Key |
|---|---|---|---|
| fact_sales | customer_id | dim_customers | customer_id |
| fact_sales | product_id | dim_products | product_id |
| fact_sales | seller_id | dim_sellers | seller_id |
| fact_sales | date_key | dim_date | date_key |
| fact_sales | category_key | dim_category | category_key |
| fact_sales | customer_location_key | dim_location | location_key |
| fact_sales | seller_location_key | dim_location | location_key |
| fact_payments | customer_id | dim_customers | customer_id |
| fact_payments | date_key | dim_date | date_key |
| fact_payments | customer_location_key | dim_location | location_key |
| dim_products | category_key | dim_category | category_key |
| dim_customers | customer_location_key | dim_location | location_key |
| dim_sellers | seller_location_key | dim_location | location_key |

## 5. Business Metrics and Calculation Rules

| Metric | Definition |
|---|---|
| Product Sales | SUM(fact_sales.price) |
| Freight Value | SUM(fact_sales.freight_value) |
| Sales Including Freight | SUM(fact_sales.total_item_value) |
| Orders With Items | COUNT(DISTINCT fact_sales.order_id) |
| Items Sold | SUM(fact_sales.quantity) |
| Average Order Value | Product Sales / Orders With Items |
| Unique Customers | COUNT(DISTINCT customer_unique_id) after joining dim_customers |
| Total Payments | SUM(fact_payments.payment_value) |
| Payment Transactions | COUNT(*) from fact_payments |
| Average Review Score | SUM(review_score_sum) / NULLIF(SUM(review_count), 0) |
| On-Time Delivery | Delivered order with delivery_delay_days <= 0 |
| Late Delivery | Delivered order with delivery_delay_days > 0 |

### 5.1 Double-Counting Prevention

- fact_sales stores one row per order item.
- fact_payments stores one row per payment transaction.
- An order can contain multiple items and multiple payments.
- Joining the two facts directly by order_id may multiply rows.
- Aggregate sales and payments separately before comparing them.
- Review counts and scores are additive only on the first order item.
- Use SUM(order_count) or COUNT(DISTINCT order_id) for order counts.

### 5.2 Delivery Rules

- delivery_days measures the number of days from purchase to actual delivery.
- delivery_delay_days compares actual delivery with estimated delivery.
- Positive delay values indicate late delivery.
- Zero or negative delay values indicate on-time or early delivery.
- Missing delivery dates are flagged rather than assigned artificial dates.
- Non-delivered orders do not receive calculated delivery durations.

### 5.3 Interpretation Limitations

- Product sales include different order statuses and should not
  automatically be interpreted as realized revenue.
- Payment totals and product sales are different business measures.
- Monthly growth reflects the available months in the dataset.
- Customer segmentation uses distinct customer identifiers.
- Geographic sales comparisons are not adjusted for population.
- Dataset row counts are snapshots, not continuously updated values.

## 6. Validation References

The project includes the following validation files:

- sql/01_data_quality.sql
- sql/02_model_validation.sql
- sql/04_final_kpi_validation.sql
- sql/05_post_automation_validation.sql

The latest reported post-execution validation returned
10 out of 10 passing KPI checks and
8 out of 8 passing curated table row-count checks.

These checks confirm the tested metrics and row counts,
but do not establish complete row-by-row equivalence.
