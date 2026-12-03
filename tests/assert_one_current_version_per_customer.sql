-- ============================================================================
-- Custom test: SCD Type 2 integrity for dim_customer
-- Passes when this query returns ZERO rows.
--
-- WHY IT MATTERS: each customer must have exactly one current version, and
-- versions must not overlap. Two open versions, or overlapping date ranges,
-- would let the point-in-time join in fct_order_lines match one order line
-- to two customer rows (fan-out) and double that customer's sales.
-- ============================================================================

WITH version_check AS (
    SELECT
        customer_id,
        COUNTIF(is_current = 'Y')                       AS current_versions,
        COUNT(*)                                        AS total_versions
    FROM {{ ref('dim_customer') }}
    GROUP BY customer_id
),

overlap_check AS (
    SELECT
        customer_id,
        expiration_date,
        LEAD(effective_date) OVER (
            PARTITION BY customer_id ORDER BY effective_date
        )                                               AS next_effective_date
    FROM {{ ref('dim_customer') }}
)

SELECT customer_id, 'not exactly one current version' AS problem
FROM version_check
WHERE current_versions <> 1

UNION ALL

SELECT customer_id, 'version ranges overlap' AS problem
FROM overlap_check
WHERE next_effective_date IS NOT NULL
  AND expiration_date > next_effective_date
