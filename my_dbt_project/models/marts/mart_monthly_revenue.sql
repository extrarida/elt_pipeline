-- Layer 3: Mart
-- Business question: How is revenue trending month over month?

WITH base AS (
    SELECT * FROM {{ ref('int_orders_enriched') }}
    WHERE customer_id IS NOT NULL
),
monthly AS (
    SELECT
        order_year,
        order_month,
        COUNT(order_id)             AS total_orders,
        COUNT(DISTINCT customer_id) AS unique_customers,
        SUM(original_amount)        AS gross_revenue,
        SUM(final_amount)           AS net_revenue,
        AVG(final_amount)           AS avg_order_value
    FROM base
    GROUP BY order_year, order_month
)
SELECT
    order_year,
    order_month,
    total_orders,
    unique_customers,
    gross_revenue,
    net_revenue,
    avg_order_value,
    SUM(net_revenue) OVER (
        ORDER BY order_year, order_month
        ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS cumulative_revenue
FROM monthly