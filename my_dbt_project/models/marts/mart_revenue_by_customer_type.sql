-- Layer 3: Mart
-- Business question: How does Premium vs Standard customer revenue compare?

WITH base AS (
    SELECT * FROM {{ ref('int_orders_enriched') }}
    WHERE customer_id IS NOT NULL
),
summary AS (
    SELECT
        customer_type,
        COUNT(DISTINCT customer_id)         AS total_customers,
        COUNT(order_id)                     AS total_orders,
        SUM(original_amount)                AS gross_revenue,
        SUM(final_amount)                   AS net_revenue,
        AVG(final_amount)                   AS avg_order_value,
        SUM(original_amount - final_amount) AS total_discount_given
    FROM base
    GROUP BY customer_type
)
SELECT
    customer_type,
    total_customers,
    total_orders,
    gross_revenue,
    net_revenue,
    avg_order_value,
    total_discount_given,
    ROUND(
        CAST(net_revenue AS FLOAT) /
        NULLIF(SUM(net_revenue) OVER (), 0) * 100
    , 2) AS pct_of_total_revenue
FROM summary