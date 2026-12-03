-- ============================================================================
-- stg_restaurants
-- Grain: one row per restaurant listing (42 rows).
-- Two listings (41 and 42) are re-entered copies of existing brands with bad
-- casing ("nonna's kitchen ", "SAKURA HOUSE") and have no orders. Casing is
-- repaired here; the duplicate is flagged in dim_restaurant.
-- ============================================================================

WITH source AS (
    SELECT
        SAFE_CAST(restaurant_id AS INT64)               AS restaurant_id,
        TRIM(restaurant_name)                           AS raw_name,
        TRIM(cuisine)                                   AS raw_cuisine,
        LPAD(CAST(zip AS STRING), 5, '0')               AS zip,
        TRIM(city)                                      AS city,
        UPPER(TRIM(state))                              AS state,
        SAFE_CAST(commission_rate AS NUMERIC)           AS commission_rate,
        SAFE_CAST(is_active AS INT64) = 1               AS is_active
    FROM {{ source('metroeats_raw', 'restaurants') }}
)

SELECT
    restaurant_id,
    -- Only names typed fully in lower or upper case are re-capitalized;
    -- INITCAP with a space delimiter keeps "Nonna's" intact.
    CASE
        WHEN raw_name = LOWER(raw_name) OR raw_name = UPPER(raw_name)
            THEN INITCAP(raw_name, ' ')
        ELSE raw_name
    END                                                 AS restaurant_name,
    -- Only all-lowercase cuisines are fixed, so "BBQ" stays "BBQ"
    CASE
        WHEN raw_cuisine = LOWER(raw_cuisine) THEN INITCAP(raw_cuisine)
        ELSE raw_cuisine
    END                                                 AS cuisine,
    zip,
    city,
    state,
    commission_rate,
    is_active
FROM source
