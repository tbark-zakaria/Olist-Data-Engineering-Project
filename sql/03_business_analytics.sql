-- ==================================================
-- Olist Data Engineering Project
-- Business Analytics
-- Amazon Athena
-- ==================================================

-- Query 01: Overall Business KPIs
SELECT
    SUM(price) AS total_product_sales,

    SUM(freight_value) AS total_freight_value,

    SUM(total_item_value) AS total_sales_including_freight,

    COUNT(DISTINCT order_id) AS total_orders_with_items,

    COUNT(DISTINCT customer_unique_id) AS total_customers,

    SUM(quantity) AS total_items_sold,

    ROUND(
        SUM(price) / COUNT(DISTINCT order_id),
        2
    ) AS average_order_value,

    (
        SELECT SUM(payment_value)
        FROM olist_curated_db.fact_payments
    ) AS total_payments,

    SUM(f.review_count) AS total_reviews,

    ROUND(
        CAST(SUM(f.review_score_sum) AS DOUBLE)
        / NULLIF(SUM(f.review_count), 0),
        2
    ) AS average_review_score

FROM olist_curated_db.fact_sales f

JOIN olist_curated_db.dim_customers c
    ON f.customer_id = c.customer_id;

    -- ==================================================
-- Query 02: Monthly Sales Analysis
-- ==================================================
WITH monthly_sales AS (

    SELECT
        SUBSTR(CAST(f.date_key AS VARCHAR), 1, 6)
            AS sales_month,

        COUNT(DISTINCT f.order_id) AS total_orders,

        COUNT(DISTINCT c.customer_unique_id)
            AS total_customers,

        SUM(f.quantity) AS total_items,

        SUM(f.price) AS product_sales,

        SUM(f.freight_value) AS freight_value,

        SUM(f.total_item_value)
            AS sales_including_freight,

        ROUND(
            SUM(f.price)
            / NULLIF(COUNT(DISTINCT f.order_id), 0),
            2
        ) AS average_order_value

    FROM olist_curated_db.fact_sales f

    JOIN olist_curated_db.dim_customers c
        ON f.customer_id = c.customer_id

    GROUP BY 1

),

monthly_growth AS (

    SELECT
        *,
        LAG(product_sales) OVER (
            ORDER BY sales_month
        ) AS previous_month_sales

    FROM monthly_sales

)

SELECT
    CONCAT(
        SUBSTR(sales_month, 1, 4),
        '-',
        SUBSTR(sales_month, 5, 2)
    ) AS sales_month,

    total_orders,
    total_customers,
    total_items,
    product_sales,
    freight_value,
    sales_including_freight,
    average_order_value,

    ROUND(
        100.0 * (product_sales - previous_month_sales)
        / NULLIF(previous_month_sales, 0),
        2
    ) AS monthly_growth_pct

FROM monthly_growth

ORDER BY sales_month;

-- ==================================================
-- Query 03: Customer Segmentation
-- ==================================================
WITH customer_activity AS (

    SELECT
        c.customer_unique_id,
        COUNT(DISTINCT f.order_id) AS total_orders,
        SUM(f.price) AS total_spending

    FROM olist_curated_db.fact_sales f

    JOIN olist_curated_db.dim_customers c
        ON f.customer_id = c.customer_id

    GROUP BY c.customer_unique_id

),

customer_segments AS (

    SELECT
        *,
        CASE
            WHEN total_orders = 1
                THEN 'One-time Customers'
            WHEN total_orders BETWEEN 2 AND 4
                THEN 'Returning Customers'
            ELSE 'Loyal Customers'
        END AS customer_segment

    FROM customer_activity

)

SELECT
    customer_segment,

    COUNT(*) AS total_customers,

    ROUND(
        100.0 * COUNT(*) / SUM(COUNT(*)) OVER (),
        2
    ) AS customer_percentage,

    SUM(total_orders) AS total_orders,

    SUM(total_spending) AS total_spending,

    ROUND(AVG(total_spending), 2)
        AS avg_customer_spending,

    ROUND(AVG(CAST(total_orders AS DOUBLE)), 2)
        AS avg_orders_per_customer

FROM customer_segments

GROUP BY customer_segment

ORDER BY total_customers DESC;

-- ==================================================
-- Query 04: Category Preview
-- ==================================================

SELECT *
FROM olist_curated_db.dim_category
LIMIT 5;

-- ==================================================
-- Query 05: Top Categories by Sales
-- ==================================================
WITH category_sales AS (

    SELECT
        COALESCE(
            c.product_category_name_english,
            c.product_category_name,
            'unknown'
        ) AS category_name,

        COUNT(DISTINCT f.order_id) AS total_orders,

        COUNT(DISTINCT f.product_id) AS unique_products,

        SUM(f.quantity) AS total_items_sold,

        SUM(f.price) AS product_sales,

        SUM(f.freight_value) AS freight_value,

        ROUND(
            SUM(f.price)
            / NULLIF(SUM(f.quantity), 0),
            2
        ) AS average_product_price

    FROM olist_curated_db.fact_sales f

    JOIN olist_curated_db.dim_category c
        ON f.category_key = c.category_key

    GROUP BY 1

)

SELECT
    RANK() OVER (
        ORDER BY product_sales DESC
    ) AS sales_rank,

    category_name,
    total_orders,
    unique_products,
    total_items_sold,
    product_sales,
    freight_value,
    average_product_price,

    ROUND(
        100.0 * product_sales
        / NULLIF(SUM(product_sales) OVER (), 0),
        2
    ) AS sales_contribution_pct

FROM category_sales

ORDER BY product_sales DESC

LIMIT 10;

-- ==================================================
-- Query 06: Top Products by Sales
-- ==================================================
WITH product_sales AS (

    SELECT
        f.product_id,

        COALESCE(
            c.product_category_name_english,
            c.product_category_name,
            'unknown'
        ) AS category_name,

        COUNT(DISTINCT f.order_id) AS total_orders,

        SUM(f.quantity) AS total_items_sold,

        SUM(f.price) AS product_sales,

        SUM(f.freight_value) AS freight_value,

        ROUND(
            SUM(f.price)
            / NULLIF(SUM(f.quantity), 0),
            2
        ) AS average_product_price

    FROM olist_curated_db.fact_sales f

    JOIN olist_curated_db.dim_category c
        ON f.category_key = c.category_key

    GROUP BY 1, 2

)

SELECT
    RANK() OVER (
        ORDER BY product_sales DESC
    ) AS sales_rank,

    product_id,
    category_name,
    total_orders,
    total_items_sold,
    product_sales,
    freight_value,
    average_product_price,

    ROUND(
        100.0 * product_sales
        / NULLIF(SUM(product_sales) OVER (), 0),
        2
    ) AS sales_contribution_pct

FROM product_sales

ORDER BY product_sales DESC

LIMIT 10;

-- ==================================================
-- Query 07: Seller Performance Analysis
-- ==================================================
WITH seller_performance AS (

    SELECT
        f.seller_id,
        s.seller_city,
        s.seller_state,

        COUNT(DISTINCT f.order_id)
            AS total_orders,

        COUNT(DISTINCT f.product_id)
            AS unique_products,

        SUM(f.quantity)
            AS total_items_sold,

        SUM(f.price)
            AS product_sales,

        SUM(f.freight_value)
            AS freight_value,

        ROUND(
            SUM(f.price)
            / NULLIF(COUNT(DISTINCT f.order_id), 0),
            2
        ) AS average_order_value

    FROM olist_curated_db.fact_sales f

    JOIN olist_curated_db.dim_sellers s
        ON f.seller_id = s.seller_id

    GROUP BY 1, 2, 3

)

SELECT
    RANK() OVER (
        ORDER BY product_sales DESC
    ) AS seller_rank,

    seller_id,
    seller_city,
    seller_state,
    total_orders,
    unique_products,
    total_items_sold,
    product_sales,
    freight_value,
    average_order_value,

    ROUND(
        100.0 * product_sales
        / NULLIF(SUM(product_sales) OVER (), 0),
        2
    ) AS sales_contribution_pct

FROM seller_performance

ORDER BY product_sales DESC

LIMIT 10;


-- ==================================================
-- Query 08: Geographical Analysis
-- ==================================================
WITH state_sales AS (

    SELECT
        c.customer_state AS state_code,

        COUNT(DISTINCT f.order_id)
            AS total_orders,

        COUNT(DISTINCT c.customer_unique_id)
            AS total_customers,

        SUM(f.quantity)
            AS total_items_sold,

        SUM(f.price)
            AS product_sales,

        SUM(f.freight_value)
            AS freight_value,

        SUM(f.total_item_value)
            AS sales_including_freight,

        ROUND(
            SUM(f.price)
            / NULLIF(COUNT(DISTINCT f.order_id), 0),
            2
        ) AS average_order_value

    FROM olist_curated_db.fact_sales f

    JOIN olist_curated_db.dim_customers c
        ON f.customer_id = c.customer_id

    GROUP BY 1

)

SELECT
    RANK() OVER (
        ORDER BY product_sales DESC
    ) AS state_rank,

    state_code,
    total_orders,
    total_customers,
    total_items_sold,
    product_sales,
    freight_value,
    sales_including_freight,
    average_order_value,

    ROUND(
        100.0 * product_sales
        / NULLIF(SUM(product_sales) OVER (), 0),
        2
    ) AS sales_contribution_pct

FROM state_sales

ORDER BY product_sales DESC;


-- ==================================================
-- Query 09: Delivery Performance Analysis
-- ==================================================
WITH order_delivery AS (

    SELECT
        order_id,
        order_status,
        delivery_days,
        delivery_delay_days,
        delivery_date_missing_flag

    FROM olist_curated_db.fact_sales

    WHERE is_first_order_item = TRUE

)

SELECT
    COUNT(*) AS total_orders,

    COUNT_IF(order_status = 'delivered')
        AS delivered_orders,

    COUNT_IF(order_status <> 'delivered')
        AS non_delivered_orders,

    COUNT_IF(delivery_date_missing_flag = 1)
        AS missing_delivery_dates,

    ROUND(AVG(delivery_days), 2)
        AS average_delivery_days,

    MIN(delivery_days)
        AS fastest_delivery_days,

    MAX(delivery_days)
        AS slowest_delivery_days,

    COUNT_IF(
        order_status = 'delivered'
        AND delivery_delay_days <= 0
    ) AS on_time_orders,

    COUNT_IF(
        order_status = 'delivered'
        AND delivery_delay_days > 0
    ) AS late_orders,

    ROUND(
        100.0 * COUNT_IF(
            order_status = 'delivered'
            AND delivery_delay_days <= 0
        )
        / NULLIF(
            COUNT_IF(
                order_status = 'delivered'
                AND delivery_delay_days IS NOT NULL
            ), 0
        ), 2
    ) AS on_time_delivery_pct,

    ROUND(
        100.0 * COUNT_IF(
            order_status = 'delivered'
            AND delivery_delay_days > 0
        )
        / NULLIF(
            COUNT_IF(
                order_status = 'delivered'
                AND delivery_delay_days IS NOT NULL
            ), 0
        ), 2
    ) AS late_delivery_pct,

    ROUND(
        AVG(
            CASE
                WHEN delivery_delay_days > 0
                THEN delivery_delay_days
            END
        ), 2
    ) AS average_delay_days

FROM order_delivery;


-- ==================================================
-- Query 10: Payment Method Analysis
-- ==================================================
WITH payment_analysis AS (

    SELECT
        payment_type,

        COUNT(*) AS total_transactions,

        COUNT(DISTINCT order_id)
            AS total_orders,

        SUM(payment_value)
            AS total_payment_value,

        ROUND(AVG(payment_value), 2)
            AS average_payment_value,

        ROUND(
            AVG(CAST(payment_installments AS DOUBLE)),
            2
        ) AS average_installments,

        MAX(payment_installments)
            AS maximum_installments

    FROM olist_curated_db.fact_payments

    GROUP BY payment_type

)

SELECT
    RANK() OVER (
        ORDER BY total_payment_value DESC
    ) AS payment_rank,

    payment_type,
    total_transactions,
    total_orders,
    total_payment_value,
    average_payment_value,
    average_installments,
    maximum_installments,

    ROUND(
        100.0 * total_transactions
        / NULLIF(SUM(total_transactions) OVER (), 0),
        2
    ) AS transaction_percentage,

    ROUND(
        100.0 * total_payment_value
        / NULLIF(SUM(total_payment_value) OVER (), 0),
        2
    ) AS payment_value_percentage

FROM payment_analysis

ORDER BY total_payment_value DESC;


-- ==================================================
-- Query 11: Customer Satisfaction Analysis
-- ==================================================
WITH order_satisfaction AS (

    SELECT
        order_id,
        delivery_days,
        review_count,
        review_score_sum,

        CASE
            WHEN order_status <> 'delivered'
                THEN 'Non-Delivered'

            WHEN delivery_delay_days IS NULL
                THEN 'Unknown Delivery'

            WHEN delivery_delay_days <= 0
                THEN 'On-Time Delivery'

            ELSE 'Late Delivery'

        END AS delivery_group

    FROM olist_curated_db.fact_sales

    WHERE is_first_order_item = TRUE

)

SELECT
    delivery_group,

    COUNT(*) AS total_orders,

    COUNT_IF(review_count > 0)
        AS reviewed_orders,

    SUM(review_count) AS total_reviews,

    ROUND(
        CAST(SUM(review_score_sum) AS DOUBLE)
        / NULLIF(SUM(review_count), 0),
        2
    ) AS average_review_score,

    ROUND(
        AVG(delivery_days),
        2
    ) AS average_delivery_days,

    ROUND(
        100.0 * COUNT_IF(review_count > 0)
        / NULLIF(COUNT(*), 0),
        2
    ) AS review_coverage_pct

FROM order_satisfaction

GROUP BY delivery_group

ORDER BY average_review_score DESC;