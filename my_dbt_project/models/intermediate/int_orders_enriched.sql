-- Layer 2: Intermediate
-- Joins clean orders with clean customers
-- Applies discount logic
-- This is the single source of truth for all mart models

WITH orders AS (
    SELECT * FROM {{ ref('stg_orders') }}
),

customers AS (
    SELECT * FROM {{ ref('stg_customers') }}
),

joined AS (
    SELECT
        o.order_id,
        o.order_date,
        o.order_month,
        o.order_year,
        o.amount   AS original_amount,
        CASE
            WHEN c.customer_type = 'Premium' THEN o.amount * 0.9
            ELSE o.amount
        END        AS final_amount,
        c.customer_id,
        c.customer_name,
        c.region,
        c.customer_type
    FROM orders o
    INNER JOIN customers c
        ON o.customer_id = c.customer_id
)

SELECT * FROM joined