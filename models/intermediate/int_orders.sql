-- ============================================================================
-- int_orders
-- Grain: one row per order (2,600 rows).
-- Collapses order lines back to the order, so that order-level measures such
-- as tip are counted ONCE. In Milestone 2 a naive SUM(tip) on the flat table
-- returned $11,160.50 instead of $5,803.00 because tip repeats on every line.
-- ============================================================================

WITH order_lines AS (
    SELECT * FROM {{ ref('stg_order_lines') }}
)

SELECT
    order_id,
    -- These attributes are identical on every line of an order
    -- (verified by the custom test assert_order_attributes_consistent)
    ANY_VALUE(order_datetime)                           AS order_datetime,
    ANY_VALUE(customer_id)                              AS customer_id,
    ANY_VALUE(restaurant_id)                            AS restaurant_id,
    ANY_VALUE(driver_id)                                AS driver_id,
    ANY_VALUE(payment_method)                           AS payment_method,
    ANY_VALUE(order_status)                             AS order_status,
    -- Tip is the same on every line; MAX returns it once and ignores NULLs
    MAX(order_tip_amount)                               AS tip_amount,
    COUNT(*)                                            AS line_count,
    SUM(quantity)                                       AS item_units,
    COUNTIF(is_quantity_outlier)                        AS outlier_line_count,
    -- Basket value excludes the quantity = 99 lines
    ROUND(SUM(IF(is_quantity_outlier, 0, unit_price * quantity)), 2)
                                                        AS reportable_gross_amount
FROM order_lines
GROUP BY order_id
