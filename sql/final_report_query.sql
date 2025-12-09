-- Final Query: Report the top 10 highest capacity stations in each region
SELECT
    name,
    region_id,
    capacity,
    station_status,
    -- Rank stations by capacity within their region
    ROW_NUMBER() OVER (PARTITION BY region_id ORDER BY capacity DESC) as capacity_rank
FROM
    `{{ params.target_dataset }}.{{ params.summary_view }}`
WHERE
    station_status = 'ACTIVE' -- Filter only for usable stations
QUALIFY
    capacity_rank <= 10 -- Keep only the top 10 stations per region
ORDER BY
    region_id,
    capacity DESC