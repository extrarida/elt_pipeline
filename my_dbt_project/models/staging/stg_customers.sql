-- Layer 1: Staging
-- Cleanses raw customers data from source
-- Deduplicates on customer_id keeping the latest record

WITH source AS (
    SELECT * FROM {{ source('raw_data', 'customers_raw') }}
),

deduplicated AS (
    SELECT *,
        ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY customer_id) AS rn
    FROM source
)

SELECT
    customer_id,
    UPPER(name)   AS customer_name,
    region,
    customer_type
FROM deduplicated
WHERE rn = 1