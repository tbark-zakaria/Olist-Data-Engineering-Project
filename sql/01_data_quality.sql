-- ==================================================
-- Olist Data Engineering Project
-- Data Quality Validation
-- Amazon Athena
-- ==================================================

-- Query 01: Clean Data Row Count Validation
SELECT 'customers' AS table_name, COUNT(*) AS row_count
FROM clean_customers

UNION ALL

SELECT 'orders', COUNT(*)
FROM clean_orders

UNION ALL

SELECT 'order_items', COUNT(*)
FROM clean_order_items

UNION ALL

SELECT 'payments', COUNT(*)
FROM clean_payments

UNION ALL

SELECT 'reviews', COUNT(*)
FROM clean_reviews

UNION ALL

SELECT 'products', COUNT(*)
FROM clean_products

UNION ALL

SELECT 'sellers', COUNT(*)
FROM clean_sellers

UNION ALL

SELECT 'geolocation', COUNT(*)
FROM clean_geolocation

UNION ALL

SELECT 'category_translation', COUNT(*)
FROM clean_category_translation

UNION ALL

SELECT 'states', COUNT(*)
FROM clean_states;


-- ==================================================
-- Query 02: Missing Key Validation
-- ==================================================
SELECT 'orders' AS table_name,
       'order_id' AS column_name,
       COUNT(*) - COUNT(order_id) AS missing_values
FROM clean_orders

UNION ALL

SELECT 'orders', 'customer_id',
       COUNT(*) - COUNT(customer_id)
FROM clean_orders

UNION ALL

SELECT 'orders', 'order_purchase_timestamp',
       COUNT(*) - COUNT(order_purchase_timestamp)
FROM clean_orders

UNION ALL

SELECT 'orders', 'order_delivered_customer_date',
       COUNT(*) - COUNT(order_delivered_customer_date)
FROM clean_orders

UNION ALL

SELECT 'customers', 'customer_id',
       COUNT(*) - COUNT(customer_id)
FROM clean_customers

UNION ALL

SELECT 'products', 'product_id',
       COUNT(*) - COUNT(product_id)
FROM clean_products

UNION ALL

SELECT 'products', 'product_category_name',
       COUNT(*) - COUNT(product_category_name)
FROM clean_products

UNION ALL

SELECT 'products', 'product_weight_g',
       COUNT(*) - COUNT(product_weight_g)
FROM clean_products

UNION ALL

SELECT 'payments', 'payment_value',
       COUNT(*) - COUNT(payment_value)
FROM clean_payments

UNION ALL

SELECT 'reviews', 'review_score',
       COUNT(*) - COUNT(review_score)
FROM clean_reviews

UNION ALL

SELECT 'reviews', 'review_comment_message',
       COUNT(*) - COUNT(review_comment_message)
FROM clean_reviews

UNION ALL

SELECT 'states', 'state_code',
       COUNT(*) - COUNT(state_code)
FROM clean_states;


-- ==================================================
-- Query 03: Entity Key Validation
-- ==================================================
SELECT 'customers' AS table_name,
       COUNT(*) AS total_rows,
       COUNT(DISTINCT customer_id) AS unique_keys,
       COUNT(*) - COUNT(DISTINCT customer_id) AS duplicate_keys
FROM clean_customers

UNION ALL

SELECT 'orders',
       COUNT(*),
       COUNT(DISTINCT order_id),
       COUNT(*) - COUNT(DISTINCT order_id)
FROM clean_orders

UNION ALL

SELECT 'products',
       COUNT(*),
       COUNT(DISTINCT product_id),
       COUNT(*) - COUNT(DISTINCT product_id)
FROM clean_products

UNION ALL

SELECT 'sellers',
       COUNT(*),
       COUNT(DISTINCT seller_id),
       COUNT(*) - COUNT(DISTINCT seller_id)
FROM clean_sellers

UNION ALL

SELECT 'states',
       COUNT(*),
       COUNT(DISTINCT state_code),
       COUNT(*) - COUNT(DISTINCT state_code)
FROM clean_states

UNION ALL

SELECT 'category_translation',
       COUNT(*),
       COUNT(DISTINCT product_category_name),
       COUNT(*) - COUNT(DISTINCT product_category_name)
FROM clean_category_translation;


-- ==================================================
-- Query 04: Order Items Key Validation
-- ==================================================
SELECT 'order_items' AS table_name,
       COUNT(*) AS total_rows,
       COUNT(DISTINCT ROW(order_id, order_item_id)) AS unique_keys,
       COUNT(*) - COUNT(DISTINCT ROW(order_id, order_item_id)) AS duplicate_keys,
       COUNT_IF(order_id IS NULL OR order_item_id IS NULL) AS missing_keys
FROM clean_order_items

UNION ALL

SELECT 'payments',
       COUNT(*),
       COUNT(DISTINCT ROW(order_id, payment_sequential)),
       COUNT(*) - COUNT(DISTINCT ROW(order_id, payment_sequential)),
       COUNT_IF(order_id IS NULL OR payment_sequential IS NULL)
FROM clean_payments;


-- ==================================================
-- Query 05: Reviews Key Validation
-- ==================================================
SELECT 'reviews' AS table_name,
       COUNT(*) AS total_rows,
       COUNT(DISTINCT review_id) AS unique_ids,
       COUNT(*) - COUNT(DISTINCT review_id) AS repeated_ids,
       COUNT_IF(review_id IS NULL) AS missing_ids,
       COUNT(*) - COUNT(DISTINCT ROW(
           review_id,
           order_id,
           review_score,
           review_comment_title,
           review_comment_message,
           review_creation_date,
           review_answer_timestamp
       )) AS duplicate_rows
FROM clean_reviews

UNION ALL

SELECT 'geolocation',
       COUNT(*),
       COUNT(DISTINCT geolocation_zip_code_prefix),
       COUNT(*) - COUNT(DISTINCT geolocation_zip_code_prefix),
       COUNT_IF(geolocation_zip_code_prefix IS NULL),
       COUNT(*) - COUNT(DISTINCT ROW(
           geolocation_zip_code_prefix,
           geolocation_lat,
           geolocation_lng,
           geolocation_city,
           geolocation_state
       ))
FROM clean_geolocation;


-- ==================================================
-- Query 06: Referential Integrity Validation
-- ==================================================
SELECT 'orders -> customers' AS relationship,
       COUNT(*) AS unmatched_records
FROM clean_orders o
LEFT JOIN clean_customers c
    ON o.customer_id = c.customer_id
WHERE c.customer_id IS NULL

UNION ALL

SELECT 'order_items -> orders', COUNT(*)
FROM clean_order_items i
LEFT JOIN clean_orders o
    ON i.order_id = o.order_id
WHERE o.order_id IS NULL

UNION ALL

SELECT 'order_items -> products', COUNT(*)
FROM clean_order_items i
LEFT JOIN clean_products p
    ON i.product_id = p.product_id
WHERE p.product_id IS NULL

UNION ALL

SELECT 'order_items -> sellers', COUNT(*)
FROM clean_order_items i
LEFT JOIN clean_sellers s
    ON i.seller_id = s.seller_id
WHERE s.seller_id IS NULL

UNION ALL

SELECT 'payments -> orders', COUNT(*)
FROM clean_payments p
LEFT JOIN clean_orders o
    ON p.order_id = o.order_id
WHERE o.order_id IS NULL

UNION ALL

SELECT 'reviews -> orders', COUNT(*)
FROM clean_reviews r
LEFT JOIN clean_orders o
    ON r.order_id = o.order_id
WHERE o.order_id IS NULL

UNION ALL

SELECT 'customers -> states', COUNT(*)
FROM clean_customers c
LEFT JOIN clean_states s
    ON c.customer_state = s.state_code
WHERE s.state_code IS NULL

UNION ALL

SELECT 'sellers -> states', COUNT(*)
FROM clean_sellers se
LEFT JOIN clean_states st
    ON se.seller_state = st.state_code
WHERE st.state_code IS NULL;


-- ==================================================
-- Query 07: Business Rules Validation
-- ==================================================
SELECT 'Negative or missing product price' AS quality_rule,
       COUNT(*) AS invalid_records
FROM clean_order_items
WHERE price < 0 OR price IS NULL

UNION ALL

SELECT 'Negative or missing freight value', COUNT(*)
FROM clean_order_items
WHERE freight_value < 0 OR freight_value IS NULL

UNION ALL

SELECT 'Negative or missing payment value', COUNT(*)
FROM clean_payments
WHERE payment_value < 0 OR payment_value IS NULL

UNION ALL

SELECT 'Invalid review score', COUNT(*)
FROM clean_reviews
WHERE review_score NOT BETWEEN 1 AND 5
   OR review_score IS NULL

UNION ALL

SELECT 'Negative payment installments', COUNT(*)
FROM clean_payments
WHERE payment_installments < 0

UNION ALL

SELECT 'Delivery before purchase', COUNT(*)
FROM clean_orders
WHERE order_delivered_customer_date
    < order_purchase_timestamp

UNION ALL

SELECT 'Approval before purchase', COUNT(*)
FROM clean_orders
WHERE order_approved_at
    < order_purchase_timestamp

UNION ALL

SELECT 'Delivered orders without delivery date', COUNT(*)
FROM clean_orders
WHERE order_status = 'delivered'
AND order_delivered_customer_date IS NULL

UNION ALL

SELECT 'Invalid latitude', COUNT(*)
FROM clean_geolocation
WHERE geolocation_lat NOT BETWEEN -90 AND 90
   OR geolocation_lat IS NULL

UNION ALL

SELECT 'Invalid longitude', COUNT(*)
FROM clean_geolocation
WHERE geolocation_lng NOT BETWEEN -180 AND 180
   OR geolocation_lng IS NULL

UNION ALL

SELECT 'Negative product dimensions or weight', COUNT(*)
FROM clean_products
WHERE product_weight_g < 0
   OR product_length_cm < 0
   OR product_height_cm < 0
   OR product_width_cm < 0;


   -- ==================================================
-- Query 08: Delivery Date Investigation
-- ==================================================
SELECT
    c.order_id,
    c.order_status,
    c.order_purchase_timestamp,
    c.order_approved_at,
    c.order_delivered_carrier_date,
    c.order_delivered_customer_date,
    c.order_estimated_delivery_date,
    r.order_delivered_customer_date AS raw_delivery_date
FROM olist_clean_db.clean_orders c
LEFT JOIN olist_raw_v2_db.raw_orders r
    ON c.order_id = r.order_id
WHERE c.order_status = 'delivered'
    AND c.order_delivered_customer_date IS NULL;
