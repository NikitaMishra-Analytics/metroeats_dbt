-- ============================================================================
-- dim_restaurant  (Type 1)
-- Grain: one row per restaurant listing (42 rows).
-- Flattens the implicit brand -> location hierarchy hidden in the name
-- ("Sakura House #4" = brand "Sakura House", location 4).
-- ============================================================================

WITH restaurants AS (
    SELECT * FROM {{ ref('stg_restaurants') }}
)

SELECT
    FARM_FINGERPRINT(CONCAT('restaurant|', CAST(restaurant_id AS STRING)))
                                                        AS restaurant_key,
    restaurant_id,                                      -- natural key
    restaurant_name,
    REGEXP_REPLACE(restaurant_name, r'\s*#\d+$', '')    AS brand_name,
    -- The first location of each brand has no "#n" suffix
    COALESCE(SAFE_CAST(REGEXP_EXTRACT(restaurant_name, r'#(\d+)$') AS INT64), 1)
                                                        AS location_number,
    cuisine,
    zip,
    city,
    state,
    commission_rate,
    is_active,
    -- TRUE for a later listing that repeats an earlier listing's name
    ROW_NUMBER() OVER (
        PARTITION BY LOWER(restaurant_name) ORDER BY restaurant_id
    ) > 1                                               AS is_duplicate_listing
FROM restaurants
