-- ==================================================
-- Olist Data Engineering Project
-- Dimensional Model Validation
-- Amazon Athena
-- ==================================================

-- Query 01: Business Join Validation
WITH joined_sales AS (

    SELECT
        f.order_id,
        f.order_item_id,
        f.price,
        f.freight_value,
        f.total_item_value,
        f.quantity,
        f.order_count,
        f.review_count,
        f.review_score_sum

    FROM olist_curated_db.fact_sales f

    INNER JOIN olist_curated_db.dim_customers c
        ON f.customer_id = c.customer_id

    INNER JOIN olist_curated_db.dim_products p
        ON f.product_id = p.product_id

    INNER JOIN olist_curated_db.dim_sellers s
        ON f.seller_id = s.seller_id

    INNER JOIN olist_curated_db.dim_date d
        ON f.date_key = d.date_key

    INNER JOIN olist_curated_db.dim_category cat
        ON f.category_key = cat.category_key

    INNER JOIN olist_curated_db.dim_location cl
        ON f.customer_location_key = cl.location_key

    INNER JOIN olist_curated_db.dim_location sl
        ON f.seller_location_key = sl.location_key

),

joined_payments AS (

    SELECT
        f.order_id,
        f.payment_sequential,
        f.payment_value

    FROM olist_curated_db.fact_payments f

    INNER JOIN olist_curated_db.dim_customers c
        ON f.customer_id = c.customer_id

    INNER JOIN olist_curated_db.dim_date d
        ON f.date_key = d.date_key

    INNER JOIN olist_curated_db.dim_location l
        ON f.customer_location_key = l.location_key

),

validation AS (

    SELECT
        'Sales row count' AS metric,
        (SELECT COUNT(*)
         FROM olist_curated_db.fact_sales)
         AS original_value,
        (SELECT COUNT(*)
         FROM joined_sales)
         AS joined_value

    UNION ALL

    SELECT
        'Total product sales',
        (SELECT SUM(price)
         FROM olist_curated_db.fact_sales),
        (SELECT SUM(price)
         FROM joined_sales)

    UNION ALL

    SELECT
        'Total freight value',
        (SELECT SUM(freight_value)
         FROM olist_curated_db.fact_sales),
        (SELECT SUM(freight_value)
         FROM joined_sales)

    UNION ALL

    SELECT
        'Total sales including freight',
        (SELECT SUM(total_item_value)
         FROM olist_curated_db.fact_sales),
        (SELECT SUM(total_item_value)
         FROM joined_sales)

    UNION ALL

    SELECT
        'Total quantity',
        (SELECT SUM(quantity)
         FROM olist_curated_db.fact_sales),
        (SELECT SUM(quantity)
         FROM joined_sales)

    UNION ALL

    SELECT
        'Total orders with items',
        (SELECT COUNT(DISTINCT order_id)
         FROM olist_curated_db.fact_sales),
        (SELECT SUM(order_count)
         FROM joined_sales)

    UNION ALL

    SELECT
        'Total review count',
        (SELECT SUM(review_count)
         FROM olist_curated_db.fact_sales),
        (SELECT SUM(review_count)
         FROM joined_sales)

    UNION ALL

    SELECT
        'Total review score sum',
        (SELECT SUM(review_score_sum)
         FROM olist_curated_db.fact_sales),
        (SELECT SUM(review_score_sum)
         FROM joined_sales)

    UNION ALL

    SELECT
        'Payment row count',
        (SELECT COUNT(*)
         FROM olist_curated_db.fact_payments),
        (SELECT COUNT(*)
         FROM joined_payments)

    UNION ALL

    SELECT
        'Total payment value',
        (SELECT SUM(payment_value)
         FROM olist_curated_db.fact_payments),
        (SELECT SUM(payment_value)
         FROM joined_payments)

)

SELECT
    metric,
    original_value,
    joined_value,
    joined_value - original_value AS difference,

    CASE
        WHEN original_value = joined_value
        THEN 'PASS'
        ELSE 'FAIL'
    END AS status

FROM validation
ORDER BY metric;


-- ==================================================
-- Query 02: Review Metrics Validation
-- ==================================================
WITH source_reviews AS (

    SELECT
        order_id,
        COUNT(review_score) AS expected_review_count,
        SUM(review_score) AS expected_score_sum,
        AVG(review_score) AS expected_avg_score
    FROM olist_clean_db.clean_reviews
    GROUP BY order_id

),

curated_reviews AS (

    SELECT
        order_id,
        SUM(review_count) AS actual_review_count,
        SUM(review_score_sum) AS actual_score_sum,
        MAX(avg_review_score) AS actual_avg_score,

        SUM(
            CASE
                WHEN is_first_order_item THEN 1
                ELSE 0
            END
        ) AS first_item_count,

        SUM(order_count) AS actual_order_count

    FROM olist_curated_db.fact_sales
    GROUP BY order_id

),

validation AS (

    SELECT
        c.*,
        COALESCE(s.expected_review_count, 0)
            AS expected_review_count,
        COALESCE(s.expected_score_sum, 0)
            AS expected_score_sum,
        s.expected_avg_score

    FROM curated_reviews c
    LEFT JOIN source_reviews s
        ON c.order_id = s.order_id

)

SELECT
    'Incorrect review count' AS quality_rule,
    COUNT(*) AS invalid_records
FROM validation
WHERE actual_review_count
    IS DISTINCT FROM expected_review_count

UNION ALL

SELECT 'Incorrect review score sum', COUNT(*)
FROM validation
WHERE actual_score_sum
    IS DISTINCT FROM expected_score_sum

UNION ALL

SELECT 'Incorrect average review score', COUNT(*)
FROM validation
WHERE actual_avg_score
    IS DISTINCT FROM expected_avg_score

UNION ALL

SELECT 'Invalid first order item count', COUNT(*)
FROM validation
WHERE first_item_count <> 1

UNION ALL

SELECT 'Incorrect order count', COUNT(*)
FROM validation
WHERE actual_order_count <> 1

UNION ALL

SELECT 'Review metrics repeated on other items',
       COUNT(*)
FROM olist_curated_db.fact_sales
WHERE is_first_order_item = FALSE
AND (
    review_count <> 0
    OR review_score_sum <> 0
)

UNION ALL

SELECT 'Invalid average review score', COUNT(*)
FROM olist_curated_db.fact_sales
WHERE avg_review_score < 1
   OR avg_review_score > 5;


   -- ==================================================
-- Query 03: Date & Delivery Validation
-- ==================================================
WITH validation AS (
    SELECT
        f.*,

        CAST(
            DATE_FORMAT(
                o.order_purchase_timestamp,
                '%Y%m%d'
            ) AS INTEGER
        ) AS expected_date_key,

        CASE
            WHEN o.order_status = 'delivered'
            THEN DATE_DIFF(
                'day',
                CAST(o.order_purchase_timestamp AS DATE),
                CAST(o.order_delivered_customer_date AS DATE)
            )
        END AS expected_delivery_days,

        CASE
            WHEN o.order_status = 'delivered'
            THEN DATE_DIFF(
                'day',
                CAST(o.order_estimated_delivery_date AS DATE),
                CAST(o.order_delivered_customer_date AS DATE)
            )
        END AS expected_delay_days,

        CASE
            WHEN o.order_status = 'delivered'
            AND o.order_delivered_customer_date IS NULL
            THEN 1
            ELSE 0
        END AS expected_missing_flag

    FROM olist_curated_db.fact_sales f
    JOIN olist_clean_db.clean_orders o
        ON f.order_id = o.order_id
)

SELECT
    'Invalid date key' AS quality_rule,
    COUNT(*) AS invalid_records
FROM validation
WHERE date_key IS DISTINCT FROM expected_date_key

UNION ALL

SELECT 'Incorrect delivery days', COUNT(*)
FROM validation
WHERE delivery_days
    IS DISTINCT FROM expected_delivery_days

UNION ALL

SELECT 'Incorrect delivery delay', COUNT(*)
FROM validation
WHERE delivery_delay_days
    IS DISTINCT FROM expected_delay_days

UNION ALL

SELECT 'Incorrect missing delivery flag', COUNT(*)
FROM validation
WHERE delivery_date_missing_flag
    IS DISTINCT FROM expected_missing_flag

UNION ALL

SELECT 'Negative delivery duration', COUNT(*)
FROM validation
WHERE delivery_days < 0

UNION ALL

SELECT 'Missing delivery date with calculated duration',
       COUNT(*)
FROM validation
WHERE delivery_date_missing_flag = 1
AND (
    delivery_days IS NOT NULL
    OR delivery_delay_days IS NOT NULL
)

UNION ALL

SELECT 'Non-delivered orders with delivery metrics',
       COUNT(*)
FROM validation
WHERE order_status <> 'delivered'
AND (
    delivery_days IS NOT NULL
    OR delivery_delay_days IS NOT NULL
);


-- ==================================================
-- Query 04: Financial Validation
-- ==================================================
WITH financial_check AS (

    SELECT
        'Total Product Sales' AS metric,
        (SELECT SUM(price)
         FROM olist_clean_db.clean_order_items)
         AS clean_value,

        (SELECT SUM(price)
         FROM olist_curated_db.fact_sales)
         AS curated_value

    UNION ALL

    SELECT
        'Total Freight Value',
        (SELECT SUM(freight_value)
         FROM olist_clean_db.clean_order_items),

        (SELECT SUM(freight_value)
         FROM olist_curated_db.fact_sales)

    UNION ALL

    SELECT
        'Total Sales Including Freight',
        (SELECT SUM(price + freight_value)
         FROM olist_clean_db.clean_order_items),

        (SELECT SUM(total_item_value)
         FROM olist_curated_db.fact_sales)

    UNION ALL

    SELECT
        'Total Payments',
        (SELECT SUM(payment_value)
         FROM olist_clean_db.clean_payments),

        (SELECT SUM(payment_value)
         FROM olist_curated_db.fact_payments)
)

SELECT
    metric,
    clean_value,
    curated_value,
    curated_value - clean_value AS difference,
    CASE
        WHEN clean_value = curated_value
        THEN 'PASS'
        ELSE 'FAIL'
    END AS status
FROM financial_check
ORDER BY metric;


-- ==================================================
-- Query 05: Foreign Key Validation
-- ==================================================
SELECT 'fact_sales -> dim_customers' AS relationship,
       COUNT(*) AS unmatched_records
FROM olist_curated_db.fact_sales f
LEFT JOIN olist_curated_db.dim_customers d
ON f.customer_id = d.customer_id
WHERE d.customer_id IS NULL

UNION ALL

SELECT 'fact_sales -> dim_products', COUNT(*)
FROM olist_curated_db.fact_sales f
LEFT JOIN olist_curated_db.dim_products d
ON f.product_id = d.product_id
WHERE d.product_id IS NULL

UNION ALL

SELECT 'fact_sales -> dim_sellers', COUNT(*)
FROM olist_curated_db.fact_sales f
LEFT JOIN olist_curated_db.dim_sellers d
ON f.seller_id = d.seller_id
WHERE d.seller_id IS NULL

UNION ALL

SELECT 'fact_sales -> dim_date', COUNT(*)
FROM olist_curated_db.fact_sales f
LEFT JOIN olist_curated_db.dim_date d
ON f.date_key = d.date_key
WHERE d.date_key IS NULL

UNION ALL

SELECT 'fact_sales -> dim_category', COUNT(*)
FROM olist_curated_db.fact_sales f
LEFT JOIN olist_curated_db.dim_category d
ON f.category_key = d.category_key
WHERE d.category_key IS NULL

UNION ALL

SELECT 'fact_sales -> customer location', COUNT(*)
FROM olist_curated_db.fact_sales f
LEFT JOIN olist_curated_db.dim_location d
ON f.customer_location_key = d.location_key
WHERE d.location_key IS NULL

UNION ALL

SELECT 'fact_sales -> seller location', COUNT(*)
FROM olist_curated_db.fact_sales f
LEFT JOIN olist_curated_db.dim_location d
ON f.seller_location_key = d.location_key
WHERE d.location_key IS NULL

UNION ALL

SELECT 'fact_payments -> dim_customers', COUNT(*)
FROM olist_curated_db.fact_payments f
LEFT JOIN olist_curated_db.dim_customers d
ON f.customer_id = d.customer_id
WHERE d.customer_id IS NULL

UNION ALL

SELECT 'fact_payments -> dim_date', COUNT(*)
FROM olist_curated_db.fact_payments f
LEFT JOIN olist_curated_db.dim_date d
ON f.date_key = d.date_key
WHERE d.date_key IS NULL

UNION ALL

SELECT 'fact_payments -> dim_location', COUNT(*)
FROM olist_curated_db.fact_payments f
LEFT JOIN olist_curated_db.dim_location d
ON f.customer_location_key = d.location_key
WHERE d.location_key IS NULL

UNION ALL

SELECT 'dim_products -> dim_category', COUNT(*)
FROM olist_curated_db.dim_products p
LEFT JOIN olist_curated_db.dim_category d
ON p.category_key = d.category_key
WHERE d.category_key IS NULL

UNION ALL

SELECT 'dim_customers -> dim_location', COUNT(*)
FROM olist_curated_db.dim_customers c
LEFT JOIN olist_curated_db.dim_location d
ON c.customer_location_key = d.location_key
WHERE d.location_key IS NULL

UNION ALL

SELECT 'dim_sellers -> dim_location', COUNT(*)
FROM olist_curated_db.dim_sellers s
LEFT JOIN olist_curated_db.dim_location d
ON s.seller_location_key = d.location_key
WHERE d.location_key IS NULL;


-- ==================================================
-- Query 06: Primary Key Validation
-- ==================================================
WITH all_keys AS (

    SELECT 'dim_category' AS table_name,
           category_key AS key_value
    FROM olist_curated_db.dim_category

    UNION ALL

    SELECT 'dim_customers', customer_id
    FROM olist_curated_db.dim_customers

    UNION ALL

    SELECT 'dim_date', CAST(date_key AS VARCHAR)
    FROM olist_curated_db.dim_date

    UNION ALL

    SELECT 'dim_location', location_key
    FROM olist_curated_db.dim_location

    UNION ALL

    SELECT 'dim_products', product_id
    FROM olist_curated_db.dim_products

    UNION ALL

    SELECT 'dim_sellers', seller_id
    FROM olist_curated_db.dim_sellers

    UNION ALL

    SELECT 'fact_sales',
           CONCAT(order_id, '_',
                  CAST(order_item_id AS VARCHAR))
    FROM olist_curated_db.fact_sales

    UNION ALL

    SELECT 'fact_payments',
           CONCAT(order_id, '_',
                  CAST(payment_sequential AS VARCHAR))
    FROM olist_curated_db.fact_payments
)

SELECT
    table_name,
    COUNT(*) AS total_rows,
    COUNT(DISTINCT key_value) AS unique_keys,
    COUNT(key_value) -
        COUNT(DISTINCT key_value) AS duplicate_keys,
    COUNT(*) -
        COUNT(key_value) AS missing_keys
FROM all_keys
GROUP BY table_name
ORDER BY table_name;


-- ==================================================
-- Query 07: Row Count Validation
-- ==================================================
SELECT 'dim_category' AS table_name, COUNT(*) AS row_count
FROM olist_curated_db.dim_category

UNION ALL

SELECT 'dim_customers', COUNT(*)
FROM olist_curated_db.dim_customers

UNION ALL

SELECT 'dim_date', COUNT(*)
FROM olist_curated_db.dim_date

UNION ALL

SELECT 'dim_location', COUNT(*)
FROM olist_curated_db.dim_location

UNION ALL

SELECT 'dim_products', COUNT(*)
FROM olist_curated_db.dim_products

UNION ALL

SELECT 'dim_sellers', COUNT(*)
FROM olist_curated_db.dim_sellers

UNION ALL

SELECT 'fact_payments', COUNT(*)
FROM olist_curated_db.fact_payments

UNION ALL

SELECT 'fact_sales', COUNT(*)
FROM olist_curated_db.fact_sales;