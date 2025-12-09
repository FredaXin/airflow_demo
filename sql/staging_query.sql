-- sql/staging_query.sql (Citi Bike Stations Master Data)
SELECT
    station_id,
    name,
    region_id,
    capacity,
    is_installed,
    is_renting,
    is_returning
FROM
    `{{ params.source_table }}`
WHERE
    -- Filter out any stations that might have capacity reported as zero or null
    capacity > 0