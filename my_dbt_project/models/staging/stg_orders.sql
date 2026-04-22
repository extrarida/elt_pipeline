-- Layer 1: Staging
-- Cleanses raw orders data from source
-- Deduplicates on order_id keeping the latest record

-- takes source from the sources.yml defined + profiles.yaml for connection
WITH source AS (
    SELECT * FROM {{ source('raw_data', 'orders_raw') }}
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
    amount,
    CAST(order_date AS DATE)        AS order_date,
    MONTH(CAST(order_date AS DATE)) AS order_month,
    YEAR(CAST(order_date AS DATE))  AS order_year
FROM deduplicated
WHERE rn = 1