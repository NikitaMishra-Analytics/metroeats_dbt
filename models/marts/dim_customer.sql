-- ============================================================================
-- dim_customer  (SCD Type 2 on location and loyalty tier)
-- Grain: one row per customer VERSION. Built from snap_customers.
-- Merges Milestone 1's customers_3nf and locations_3nf into one dimension:
-- city and state are flattened onto the customer, removing the
-- orders -> customers -> locations join chain from Milestone 2.
-- ============================================================================

WITH versions AS (
    SELECT
        customer_id,
        zip,
        city,
        state,
        loyalty_tier,
        dbt_scd_id,
        dbt_valid_from,
        dbt_valid_to,
        ROW_NUMBER() OVER (
            PARTITION BY customer_id ORDER BY dbt_valid_from
        )                                               AS version_number
    FROM {{ ref('snap_customers') }}
),

current_attributes AS (
    -- Type 1 and Type 0 attributes always show the latest source value
    SELECT customer_id, first_name, last_name, email, phone, signup_date
    FROM {{ ref('stg_customers') }}
)

SELECT
    -- Surrogate key: a stable integer hash of the snapshot's version id
    FARM_FINGERPRINT(v.dbt_scd_id)                      AS customer_key,
    v.customer_id,                                      -- natural key
    c.first_name,
    c.last_name,
    CONCAT(c.first_name, ' ', c.last_name)              AS full_name,
    c.email,
    c.phone,
    v.zip,
    v.city,
    v.state,
    v.loyalty_tier,
    c.signup_date,
    v.version_number,
    -- The first version is back-dated so it covers every historical order.
    -- (The snapshot was first taken in 2026, but orders run Jan 2024 to
    -- Feb 2025, and signup_date is later than the order date on 2,262 of the 5,009 lines, so
    -- neither date can be used as the start of the first version.)
    CASE
        WHEN v.version_number = 1 THEN DATE '1900-01-01'
        ELSE DATE(v.dbt_valid_from)
    END                                                 AS effective_date,
    COALESCE(DATE(v.dbt_valid_to), DATE '9999-12-31')   AS expiration_date,
    IF(v.dbt_valid_to IS NULL, 'Y', 'N')                AS is_current
FROM versions AS v
JOIN current_attributes AS c
    ON v.customer_id = c.customer_id
