-- Layer 1: Staging
-- Cleanses raw orders data from source
-- Deduplicates on order_id keeping the latest record

-- takes source from the sources.yml defined + profiles.yaml for connection
-- models/staging/stg_orders.sql
-- Incremental: on first run builds the full table.
-- On subsequent runs, only processes rows newer than the max order_date
-- already in this model's table.

{{ config(
    materialized = 'incremental',
    unique_key   = 'order_id'
) }}

WITH source AS (
    SELECT * FROM {{ source('raw_data', 'orders_raw') }}

    {% if is_incremental() %}
        -- Only grab rows newer than what's already in stg_orders
        -- {{ this }} refers to stg_orders' own table in the warehouse
        WHERE order_date > (SELECT MAX(order_date) FROM {{ this }})
    {% endif %}
),

deduplicated AS (
    SELECT *,
        ROW_NUMBER() OVER (
            PARTITION BY order_id
            ORDER BY order_date DESC
        ) AS rn
    FROM source
)

SELECT
    order_id,
    customer_id,
    CAST(amount AS FLOAT)                   AS amount,
    CAST(order_date AS DATE)                AS order_date,
    MONTH(CAST(order_date AS DATE))         AS order_month,
    YEAR(CAST(order_date AS DATE))          AS order_year
FROM deduplicated
WHERE rn = 1