-- ============================================================================
-- Custom test: tips are counted once per order, never once per line
-- Passes when this query returns ZERO rows.
--
-- WHY IT MATTERS: tip repeats on every line of an order in the raw export.
-- In Milestone 2 a naive SUM(tip) on the flat table returned $11,160.50
-- instead of $5,803.00 for delivered orders. This test recomputes the tip
-- total for ALL orders (delivered and cancelled) from exactly one line per
-- order in staging and compares it with fct_orders. It deliberately has no
-- status filter, so the grain is checked for every order. Any difference
-- means the order grain broke.
-- ============================================================================

WITH expected AS (
    SELECT ROUND(SUM(order_tip_amount), 2) AS total_tips
    FROM {{ ref('stg_order_lines') }}
    WHERE order_line_number = 1
),

actual AS (
    SELECT ROUND(SUM(tip_amount), 2) AS total_tips
    FROM {{ ref('fct_orders') }}
)

SELECT
    e.total_tips AS expected_tips,
    a.total_tips AS fact_tips
FROM expected AS e
CROSS JOIN actual AS a
WHERE e.total_tips <> a.total_tips
