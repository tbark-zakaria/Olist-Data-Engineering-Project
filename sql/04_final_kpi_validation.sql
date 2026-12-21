-- ==================================================
-- Olist Data Engineering Project
-- Final Business KPI Validation
-- Amazon Athena
-- ==================================================

-- 01. Final Validation of 16 Business KPIs
WITH sales_kpis AS (

    SELECT
        COUNT(*) AS sales_rows,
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

delivery_kpis AS (

    SELECT
        COUNT_IF(order_status = 'delivered')
            AS delivered_orders,

        COUNT_IF(order_status <> 'delivered')
            AS non_delivered_orders,

        COUNT_IF(delivery_date_missing_flag = 1)
            AS missing_delivery_dates,

        COUNT_IF(
            order_status = 'delivered'
            AND delivery_delay_days <= 0
        ) AS on_time_orders,

        COUNT_IF(
            order_status = 'delivered'
            AND delivery_delay_days > 0
        ) AS late_orders

    FROM olist_curated_db.fact_sales

    WHERE is_first_order_item = TRUE

),

validation AS (

    SELECT 'Sales rows' AS metric,
        112650 AS expected_value,
        sales_rows AS actual_value
    FROM sales_kpis

    UNION ALL

    SELECT 'Total orders', 98666, total_orders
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

    SELECT 'Total sales including freight',
        15843553.24, total_sales
    FROM sales_kpis

    UNION ALL

    SELECT 'Total reviews', 98465, total_reviews
    FROM sales_kpis

    UNION ALL

    SELECT 'Review score sum', 404161, review_score_sum
    FROM sales_kpis

    UNION ALL

    SELECT 'Payment transactions', 103886,
        total_transactions
    FROM payment_kpis

    UNION ALL

    SELECT 'Total payments', 16008872.12, total_payments
    FROM payment_kpis

    UNION ALL

    SELECT 'Delivered orders', 96478, delivered_orders
    FROM delivery_kpis

    UNION ALL

    SELECT 'Non-delivered orders', 2188, non_delivered_orders
    FROM delivery_kpis

    UNION ALL

    SELECT 'Missing delivery dates', 8, missing_delivery_dates
    FROM delivery_kpis

    UNION ALL

    SELECT 'On-time orders', 89936, on_time_orders
    FROM delivery_kpis

    UNION ALL

    SELECT 'Late orders', 6534, late_orders
    FROM delivery_kpis

)

SELECT
    metric,
    expected_value,
    actual_value,
    actual_value - expected_value AS difference,

    CASE
        WHEN expected_value = actual_value
        THEN 'PASS'
        ELSE 'FAIL'
    END AS status

FROM validation

ORDER BY metric;
