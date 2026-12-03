-- ============================================================================
-- Custom test: order line amounts obey MetroEats business rules
-- Passes when this query returns ZERO rows.
--
-- WHY IT MATTERS: every revenue figure is built from gross_line_amount and
-- net_line_amount. A zero or negative quantity or price, a discount larger
-- than the line it applies to, or a stored amount that disagrees with
-- unit_price * quantity would make net sales wrong without causing any error.
-- The source's own line_total is used as an independent cross-check.
-- ============================================================================

SELECT
    f.order_line_key,
    f.order_id,
    f.quantity,
    f.unit_price,
    f.gross_line_amount,
    f.discount_amount,
    s.source_line_total
FROM {{ ref('fct_order_lines') }} AS f
JOIN {{ ref('stg_order_lines') }} AS s
    ON f.order_id = s.order_id
    AND f.order_line_number = s.order_line_number
WHERE f.quantity <= 0
   OR f.unit_price <= 0
   OR f.discount_amount < 0
   OR f.discount_amount > f.gross_line_amount
   OR f.gross_line_amount <> s.source_line_total
