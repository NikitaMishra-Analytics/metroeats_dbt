-- ============================================================================
-- dim_order_profile  (junk dimension, Type 0)
-- Grain: one row per combination of payment method and order status (6 rows).
-- Two low-cardinality flags that would otherwise be two tiny dimensions or
-- free text on the fact table.
-- ============================================================================

WITH payment_methods AS (
    SELECT DISTINCT payment_method FROM {{ ref('stg_order_lines') }}
),

order_statuses AS (
    SELECT DISTINCT order_status FROM {{ ref('stg_order_lines') }}
)

SELECT
    FARM_FINGERPRINT(CONCAT(p.payment_method, '|', s.order_status))
                                                        AS order_profile_key,
    p.payment_method,
    CASE p.payment_method
        WHEN 'paypal'    THEN 'PayPal'
        WHEN 'apple_pay' THEN 'Apple Pay'
        WHEN 'card'      THEN 'Card'
    END                                                 AS payment_method_label,
    IF(p.payment_method = 'card', 'Card', 'Digital wallet')
                                                        AS payment_type,
    s.order_status,
    INITCAP(s.order_status)                             AS order_status_label,
    s.order_status = 'delivered'                        AS is_delivered
FROM payment_methods AS p
CROSS JOIN order_statuses AS s
