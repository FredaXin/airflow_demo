SELECT
    station_id,
    name,
    region_id,
    capacity,
    is_installed,
    is_renting,
    is_returning,
    -- Determine the current status of the station for reporting
    CASE
        WHEN is_installed = FALSE THEN 'DECOMMISSIONED'
        WHEN is_renting = FALSE OR is_returning = FALSE THEN 'LIMITED_SERVICE'
        ELSE 'ACTIVE'
    END AS station_status,
    -- Calculate capacity distribution per region
    SUM(capacity) OVER (PARTITION BY region_id) AS total_region_capacity
FROM
    `{{ params.target_dataset }}.{{ params.staging_table }}`