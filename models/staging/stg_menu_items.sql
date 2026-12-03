-- ============================================================================
-- stg_menu_items
-- Grain: one row per menu item (150 rows).
-- Note: listed_restaurant_id disagrees with the restaurant on the order for
-- 4,881 of 5,009 order lines, so it is kept for reference only and is not
-- used as a hierarchy in dim_menu_item.
-- ============================================================================

SELECT
    SAFE_CAST(item_id AS INT64)                         AS item_id,
    SAFE_CAST(restaurant_id AS INT64)                   AS listed_restaurant_id,
    TRIM(item_name)                                     AS item_name,
    INITCAP(TRIM(item_category))                        AS item_category,
    ROUND(SAFE_CAST(base_price AS NUMERIC), 2)          AS base_price
FROM {{ source('metroeats_raw', 'menu_items') }}
