-- ============================================================================
-- fct_order_lines  (primary fact table)
-- Grain: ONE ROW PER ORDER LINE ITEM (5,009 rows).
-- Degenerate dimensions: order_id and order_line_number.
-- Tip is intentionally NOT stored here: it is recorded once per order and
-- would be double-counted when summed across lines. It lives in fct_orders.
-- ============================================================================

WITH order_lines AS (
    SELECT * FROM {{ ref('stg_order_lines') }}
),

customers AS (
    SELECT customer_key, customer_id, effective_date, expiration_date
    FROM {{ ref('dim_customer') }}
)

SELECT
    -- Surrogate key for the fact row
    FARM_FINGERPRINT(CONCAT(CAST(ol.order_id AS STRING), '-',
                            CAST(ol.order_line_number AS STRING)))
                                                        AS order_line_key,

    -- Degenerate dimensions (DD)
    ol.order_id,
    ol.order_line_number,

    -- Foreign keys to the dimensions
    dd.date_key,
    dc.customer_key,
    dr.restaurant_key,
    dm.menu_item_key,
    dv.driver_key,
    dp.order_profile_key,

    ol.order_datetime,

    -- Facts
    ol.quantity,                                        -- fully additive
    ol.unit_price,                                      -- non-additive
    ROUND(ol.unit_price * ol.quantity, 2)               AS gross_line_amount,   -- fully additive
    COALESCE(ol.discount_amount, 0)                     AS discount_amount,     -- fully additive
    ROUND(ol.unit_price * ol.quantity - COALESCE(ol.discount_amount, 0), 2)
                                                        AS net_line_amount,     -- fully additive

    -- Flags that replace the three rules repeated in every Milestone 2 query
    ol.is_quantity_outlier,
    dp.is_delivered AND NOT ol.is_quantity_outlier      AS is_reportable_sale

FROM order_lines AS ol
LEFT JOIN {{ ref('dim_date') }} AS dd
    ON dd.full_date = DATE(ol.order_datetime)
-- Point-in-time join: attach the customer version that was valid on the order date
LEFT JOIN customers AS dc
    ON dc.customer_id = ol.customer_id
    AND DATE(ol.order_datetime) >= dc.effective_date
    AND DATE(ol.order_datetime) <  dc.expiration_date
LEFT JOIN {{ ref('dim_restaurant') }} AS dr
    ON dr.restaurant_id = ol.restaurant_id
LEFT JOIN {{ ref('dim_menu_item') }} AS dm
    ON dm.item_id = ol.item_id
LEFT JOIN {{ ref('dim_driver') }} AS dv
    ON dv.driver_id = ol.driver_id
LEFT JOIN {{ ref('dim_order_profile') }} AS dp
    ON dp.payment_method = ol.payment_method
    AND dp.order_status = ol.order_status
