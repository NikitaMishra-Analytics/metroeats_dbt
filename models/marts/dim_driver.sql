-- ============================================================================
-- dim_driver  (Type 1)
-- Grain: one row per driver (30 rows).
-- ============================================================================

WITH drivers AS (
    SELECT * FROM {{ ref('stg_drivers') }}
)

SELECT
    FARM_FINGERPRINT(CONCAT('driver|', CAST(driver_id AS STRING)))
                                                        AS driver_key,
    driver_id,                                          -- natural key
    driver_name,
    SPLIT(driver_name, ' ')[SAFE_OFFSET(0)]             AS first_name,
    SPLIT(driver_name, ' ')[SAFE_OFFSET(1)]             AS last_name,
    vehicle_type,
    region,
    hire_date,
    driver_status,
    driver_status = 'Active'                            AS is_currently_active
FROM drivers
