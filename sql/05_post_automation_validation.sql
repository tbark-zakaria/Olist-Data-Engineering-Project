-- ==================================================
-- Olist Data Engineering Project
-- Post-Automation Validation
-- Amazon Athena
-- ==================================================

-- 01. Post-Automation KPI Validation
WITH sales_kpis AS (

    SELECT
        COUNT(DISTINCT f.order_id) AS total_orders,
        COUNT(DISTINCT c.customer_unique_id) AS total_customers,
        SUM(f.quantity) AS total_items,
        SUM(f.price) AS product_sales,
        SUM(f.freight_value) AS freight_value,
        SUM(f.total_item_value) AS total_sales,
        SUM(f.review_count) AS total_reviews,
        SUM(f.review_score_sum) AS review_score_sum

    FROM olist_curated_db.fact_sales f

    JOIN olist_curated_db.dim_customers c
        ON f.customer_id = c.customer_id

),

payment_kpis AS (

    SELECT
        COUNT(*) AS total_transactions,
        SUM(payment_value) AS total_payments

    FROM olist_curated_db.fact_payments

),

validation AS (

    SELECT 'Total orders' AS metric,
        98666 AS expected_value,
        total_orders AS actual_value
    FROM sales_kpis

    UNION ALL

    SELECT 'Unique customers', 95420, total_customers
    FROM sales_kpis

    UNION ALL

    SELECT 'Total items', 112650, total_items
    FROM sales_kpis

    UNION ALL

    SELECT 'Product sales', 13591643.70, product_sales
    FROM sales_kpis

    UNION ALL

    SELECT 'Freight value', 2251909.54, freight_value
    FROM sales_kpis

    UNION ALL

    SELECT 'Total sales', 15843553.24, total_sales
    FROM sales_kpis

    UNION ALL

    SELECT 'Total reviews', 98465, total_reviews
    FROM sales_kpis

    UNION ALL

    SELECT 'Review score sum', 404161, review_score_sum
    FROM sales_kpis

    UNION ALL

    SELECT 'Payment transactions', 103886, total_transactions
    FROM payment_kpis

    UNION ALL

    SELECT 'Total payments', 16008872.12, total_payments
    FROM payment_kpis

)

SELECT
    metric,
    expected_value,
    actual_value,
    ROUND(actual_value - expected_value, 2) AS difference,

    CASE
        WHEN ROUND(actual_value, 2) = ROUND(expected_value, 2)
        THEN 'PASS'
        ELSE 'FAIL'
    END AS status

FROM validation

ORDER BY metric;

-- ==================================================
-- 02. Post-Automation Row Count Validation
-- ==================================================
WITH table_counts AS (

    SELECT 'dim_category' AS table_name,
        74 AS expected_count,
        COUNT(*) AS actual_count
    FROM olist_curated_db.dim_category

    UNION ALL

    SELECT 'dim_customers', 99441, COUNT(*)
    FROM olist_curated_db.dim_customers

    UNION ALL

    SELECT 'dim_date', 774, COUNT(*)
    FROM olist_curated_db.dim_date

    UNION ALL

    SELECT 'dim_location', 19219, COUNT(*)
    FROM olist_curated_db.dim_location

    UNION ALL

    SELECT 'dim_products', 32951, COUNT(*)
    FROM olist_curated_db.dim_products

    UNION ALL

    SELECT 'dim_sellers', 3095, COUNT(*)
    FROM olist_curated_db.dim_sellers

    UNION ALL

    SELECT 'fact_payments', 103886, COUNT(*)
    FROM olist_curated_db.fact_payments

    UNION ALL

    SELECT 'fact_sales', 112650, COUNT(*)
    FROM olist_curated_db.fact_sales

)

SELECT
    table_name,
    expected_count,
    actual_count,
    actual_count - expected_count AS difference,

    CASE
        WHEN expected_count = actual_count
        THEN 'PASS'
        ELSE 'FAIL'
    END AS status

FROM table_counts

ORDER BY table_name;