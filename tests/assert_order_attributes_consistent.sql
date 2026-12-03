-- ============================================================================
-- Custom test: order-level attributes are identical on every line of an order
-- Passes when this query returns ZERO rows.
--
-- WHY IT MATTERS: int_orders and fct_orders take customer, restaurant,
-- driver, payment, status and tip from ANY line of the order. That is only
-- safe if these values never differ within an order. If they did, the order
-- grain would be ambiguous and fct_orders could report the wrong customer or
-- the wrong tip.
-- ============================================================================

SELECT
    order_id
FROM {{ ref('stg_order_lines') }}
GROUP BY order_id
HAVING COUNT(DISTINCT customer_id)    > 1
    OR COUNT(DISTINCT restaurant_id)  > 1
    OR COUNT(DISTINCT driver_id)      > 1
    OR COUNT(DISTINCT payment_method) > 1
    OR COUNT(DISTINCT order_status)   > 1
    OR COUNT(DISTINCT order_datetime) > 1
    OR COUNT(DISTINCT COALESCE(order_tip_amount, -1)) > 1
