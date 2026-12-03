-- ============================================================================
-- Custom test: the star schema neither drops nor duplicates order lines
-- Passes when this query returns ZERO rows.
--
-- WHY IT MATTERS: fct_order_lines joins six dimensions, one of them through a
-- point-in-time range. A broken join could add rows (fan-out) or lose them
-- (orphans) while every key test still passed. Comparing the row count and
-- the gross sales total with staging catches both in one check.
-- ============================================================================

WITH staging AS (
    SELECT
        COUNT(*)                                        AS line_rows,
        ROUND(SUM(unit_price * quantity), 2)            AS gross_sales
    FROM {{ ref('stg_order_lines') }}
),

fact AS (
    SELECT
        COUNT(*)                                        AS line_rows,
        ROUND(SUM(gross_line_amount), 2)                AS gross_sales
    FROM {{ ref('fct_order_lines') }}
)

SELECT
    s.line_rows   AS staging_rows,
    f.line_rows   AS fact_rows,
    s.gross_sales AS staging_gross_sales,
    f.gross_sales AS fact_gross_sales
FROM staging AS s
CROSS JOIN fact AS f
WHERE s.line_rows <> f.line_rows
   OR s.gross_sales <> f.gross_sales
