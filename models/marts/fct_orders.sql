-- ============================================================================
-- fct_orders  (companion fact table at the order grain)
-- Grain: ONE ROW PER ORDER (2,600 rows).
-- Holds the order-level measures that cannot live on fct_order_lines without
-- being repeated, above all tip. Shares the same conformed dimensions.
-- ============================================================================

WITH orders AS (
    SELECT * FROM {{ ref('int_orders') }}
),

customers AS (
    SELECT customer_key, customer_id, effective_date, expiration_date
    FROM {{ ref('dim_customer') }}
)

SELECT
    o.order_id,                                         -- degenerate dimension and key

    dd.date_key,
    dc.customer_key,
    dr.restaurant_key,
    dv.driver_key,
    dp.order_profile_key,

    o.order_datetime,

    -- Facts
    o.line_count,                                       -- fully additive
    o.item_units,                                       -- fully additive
    o.outlier_line_count,                               -- fully additive
    o.reportable_gross_amount,                          -- fully additive
    o.tip_amount,                                       -- fully additive at this grain; NULL = not recorded
    o.tip_amount IS NOT NULL                            AS is_tip_recorded

FROM orders AS o
LEFT JOIN {{ ref('dim_date') }} AS dd
    ON dd.full_date = DATE(o.order_datetime)
LEFT JOIN customers AS dc
    ON dc.customer_id = o.customer_id
    AND DATE(o.order_datetime) >= dc.effective_date
    AND DATE(o.order_datetime) <  dc.expiration_date
LEFT JOIN {{ ref('dim_restaurant') }} AS dr
    ON dr.restaurant_id = o.restaurant_id
LEFT JOIN {{ ref('dim_driver') }} AS dv
    ON dv.driver_id = o.driver_id
LEFT JOIN {{ ref('dim_order_profile') }} AS dp
    ON dp.payment_method = o.payment_method
    AND dp.order_status = o.order_status
