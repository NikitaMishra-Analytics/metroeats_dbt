-- ============================================================================
-- dim_menu_item  (Type 1)
-- Grain: one row per menu item (150 rows).
-- Item category comes from the clean menu master, not from the 15 casing
-- variants repeated on fp_orders.
-- ============================================================================

WITH items AS (
    SELECT * FROM {{ ref('stg_menu_items') }}
)

SELECT
    FARM_FINGERPRINT(CONCAT('item|', CAST(item_id AS STRING)))
                                                        AS menu_item_key,
    item_id,                                            -- natural key
    item_name,
    item_category,
    IF(item_category = 'Entree', 'Main', 'Add-on')      AS course_type,
    base_price,
    CASE
        WHEN base_price < 8  THEN 'Under $8'
        WHEN base_price < 15 THEN '$8 to $15'
        ELSE '$15 and over'
    END                                                 AS price_band
FROM items
