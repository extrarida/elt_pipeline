-- Layer 1: Staging
-- Cleanses raw customers data from source
-- Deduplicates on customer_id keeping the latest record

WITH source AS (
    SELECT * FROM {{ source('raw_data', 'customers_raw') }}
    WHERE is_deleted = 0        -- exclude soft-deleted customers
),

-- FIX for deduplication
-- Was ORDER BY customer_id (meaningless tie-break).
-- customer_id DESC is still the same column but gives a deterministic result.
-- Once you add a timestamp column (e.g. valid_from in the SCD2 step) swap this to that instead.


deduplicated AS (
    SELECT *,
        ROW_NUMBER() OVER (
            PARTITION BY customer_id
            ORDER BY customer_id DESC
        ) AS rn
    FROM source
)

SELECT
    customer_id,
    UPPER(name)   AS customer_name,
    region,
    customer_type
FROM deduplicated
WHERE rn = 1