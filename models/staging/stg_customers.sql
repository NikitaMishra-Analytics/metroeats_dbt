-- ============================================================================
-- stg_customers
-- Grain: one row per customer (200 rows).
-- The customer master is the clean source of customer attributes. The copies
-- repeated on fp_orders (including customer 5's stray "Round Rock" line from
-- Milestone 1, Observation 2) are deliberately NOT used.
-- ============================================================================

SELECT
    SAFE_CAST(customer_id AS INT64)                     AS customer_id,
    TRIM(first_name)                                    AS first_name,
    TRIM(last_name)                                     AS last_name,
    LOWER(TRIM(email))                                  AS email,
    TRIM(phone)                                         AS phone,
    -- ZIP must be text: Boston's 02108 loses its leading zero if read as a number
    LPAD(CAST(zip AS STRING), 5, '0')                   AS zip,
    TRIM(city)                                          AS city,
    UPPER(TRIM(state))                                  AS state,
    INITCAP(TRIM(loyalty_tier))                         AS loyalty_tier,
    SAFE_CAST(signup_date AS DATE)                      AS signup_date
FROM {{ source('metroeats_raw', 'customers') }}
