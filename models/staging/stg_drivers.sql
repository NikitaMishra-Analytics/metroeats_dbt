-- ============================================================================
-- stg_drivers
-- Grain: one row per driver (30 rows).
-- ============================================================================

SELECT
    SAFE_CAST(driver_id AS INT64)                       AS driver_id,
    TRIM(driver_name)                                   AS driver_name,
    TRIM(vehicle_type)                                  AS vehicle_type,
    TRIM(region)                                        AS region,
    SAFE_CAST(hire_date AS DATE)                        AS hire_date,
    INITCAP(TRIM(status))                               AS driver_status
FROM {{ source('metroeats_raw', 'drivers') }}
