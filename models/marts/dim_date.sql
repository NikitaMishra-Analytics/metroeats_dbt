-- ============================================================================
-- dim_date  (Type 0)
-- Grain: one row per calendar day, covering every full year that has orders
-- (2024-01-01 to 2025-12-31, 731 rows).
-- Replaces the DATE_TRUNC calls that every Milestone 2 trend query needed.
-- ============================================================================

WITH bounds AS (
    SELECT
        MIN(DATE(order_datetime))                       AS first_order_date,
        MAX(DATE(order_datetime))                       AS last_order_date
    FROM {{ ref('stg_order_lines') }}
),

calendar AS (
    SELECT
        calendar_day                                    AS full_date,
        b.first_order_date,
        b.last_order_date
    FROM bounds AS b,
        UNNEST(GENERATE_DATE_ARRAY(
            DATE_TRUNC(b.first_order_date, YEAR),
            LAST_DAY(b.last_order_date, YEAR)
        )) AS calendar_day
)

SELECT
    CAST(FORMAT_DATE('%Y%m%d', full_date) AS INT64)     AS date_key,  -- e.g. 20240117
    full_date,
    EXTRACT(YEAR FROM full_date)                        AS year_number,
    EXTRACT(QUARTER FROM full_date)                     AS quarter_number,
    CONCAT('Q', CAST(EXTRACT(QUARTER FROM full_date) AS STRING))
                                                        AS quarter_name,
    EXTRACT(MONTH FROM full_date)                       AS month_number,
    FORMAT_DATE('%B', full_date)                        AS month_name,
    FORMAT_DATE('%Y-%m', full_date)                     AS year_month,
    EXTRACT(ISOWEEK FROM full_date)                     AS iso_week_number,
    EXTRACT(DAYOFWEEK FROM full_date)                   AS day_of_week_number,  -- 1 = Sunday
    FORMAT_DATE('%A', full_date)                        AS day_name,
    EXTRACT(DAYOFWEEK FROM full_date) IN (1, 7)         AS is_weekend,
    -- FALSE for February 2025 (data ends on Feb 4) and for months with no data,
    -- so trend reports can exclude partial months (Milestone 2, Query 2)
    DATE_TRUNC(full_date, MONTH) >= first_order_date
        AND LAST_DAY(full_date, MONTH) <= last_order_date
                                                        AS is_complete_month
FROM calendar
