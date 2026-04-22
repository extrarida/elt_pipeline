-- dbt run --target fabric --project-dir my_dbt_project --profiles-dir ~/.dbt
-- Layer 3: Mart
-- Business question: How much revenue is each region generating?

WITH base AS (
    SELECT * FROM {{ ref('int_orders_enriched') }}
    WHERE customer_id IS NOT NULL
)
SELECT
    region,
    COUNT(order_id)             AS total_orders,
    SUM(original_amount)        AS gross_revenue,
    SUM(final_amount)           AS net_revenue,
    AVG(final_amount)           AS avg_order_value,
    MIN(order_date)             AS first_order_date,
    MAX(order_date)             AS last_order_date
FROM base
GROUP BY region