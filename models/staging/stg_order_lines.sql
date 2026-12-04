-- ============================================================================
-- stg_order_lines
-- Grain: one row per order line item (5,009 rows after de-duplication).
-- Cleans, renames and type-casts the raw fp_orders export. It also assigns
-- order_line_number and is_quantity_outlier, because both int_orders and
-- fct_order_lines need them; reporting flags such as is_reportable_sale are
-- added in the marts.
-- ============================================================================

WITH source AS (
    -- Milestone 1, Observation: two order lines are exact duplicates of
    -- another row. SELECT DISTINCT removes them (5,011 -> 5,009 rows).
    SELECT DISTINCT *
    FROM {{ source('metroeats_raw', 'orders') }}
),

renamed AS (
    SELECT
        SAFE_CAST(order_id AS INT64)                    AS order_id,
        SAFE_CAST(order_datetime AS DATETIME)           AS order_datetime,
        SAFE_CAST(customer_id AS INT64)                 AS customer_id,
        SAFE_CAST(restaurant_id AS INT64)               AS restaurant_id,
        SAFE_CAST(driver_id AS INT64)                   AS driver_id,
        SAFE_CAST(item_id AS INT64)                     AS item_id,
        ROUND(SAFE_CAST(unit_price AS NUMERIC), 2)      AS unit_price,
        SAFE_CAST(quantity AS INT64)                    AS quantity,
        ROUND(SAFE_CAST(line_total AS NUMERIC), 2)      AS source_line_total,
        -- Dollar discount per line; NULL means no discount was recorded
        ROUND(SAFE_CAST(discount AS NUMERIC), 2)        AS discount_amount,
        -- Order-level value repeated on every line of the order (do not sum here)
        ROUND(SAFE_CAST(tip AS NUMERIC), 2)             AS order_tip_amount,
        -- Milestone 1, Observation 3: five casings for two statuses, and
        -- mixed casing in payment method. Standardize once, here.
        LOWER(TRIM(payment_method))                     AS payment_method,
        LOWER(TRIM(order_status))                       AS order_status,
        -- Kept only as a deterministic tie-breaker for the line number below
        LOWER(TRIM(item_category))                      AS source_item_category
    FROM source
)

SELECT
    order_id,
    -- An order can contain the same item on two separate lines (21 orders),
    -- so (order_id, item_id) is not unique. A line number per order is the
    -- degenerate-dimension part of the fact table's natural key.
    ROW_NUMBER() OVER (
        PARTITION BY order_id
        ORDER BY item_id, quantity, discount_amount, unit_price, source_item_category
    )                                                   AS order_line_number,
    order_datetime,
    customer_id,
    restaurant_id,
    driver_id,
    item_id,
    unit_price,
    quantity,
    source_line_total,
    discount_amount,
    order_tip_amount,
    payment_method,
    order_status,
    -- Milestone 1, Observation 1: 62 lines carry an implausible quantity of 99.
    -- They are kept (not deleted) and flagged, so the decision is auditable.
    quantity = 99                                       AS is_quantity_outlier
FROM renamed
