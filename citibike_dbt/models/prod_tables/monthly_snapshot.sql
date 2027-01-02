{{ config(materialized='table') }}

WITH base AS (
    SELECT
        station_id,
        DATE_TRUNC('month', ingested_at AT TIME ZONE 'America/New_York')::date AS snapshot_month, --converting timestampz to nyc time and then zeroing out time and then returning only date
        num_bikes_available,
        num_ebikes_available,
        num_bikes_disabled,
        num_docks_available,
        num_docks_disabled,
        COALESCE(num_scooters_available, 0) AS num_scooters_available,
        COALESCE(num_scooters_unavailable, 0) AS num_scooters_unavailable
    FROM {{ ref('stg_station_status') }}
    WHERE is_installed = TRUE
      AND is_renting = TRUE
      AND is_returning = TRUE
)

SELECT
    station_id,
    snapshot_month,
    ROUND(AVG(num_bikes_available), 2) AS avg_bikes_available,
    ROUND(AVG(num_ebikes_available), 2) AS avg_ebikes_available,
    ROUND(100.0 * COUNT(*) FILTER (WHERE num_ebikes_available = 0) / COUNT(*), 1) AS pct_no_ebikes, --calculating percentage of time a particular station was out of ebikes
    ROUND(AVG(num_bikes_disabled), 2) AS avg_bikes_disabled,
    ROUND(AVG(num_docks_available), 2) AS avg_docks_available,
    ROUND(AVG(num_docks_disabled), 2) AS avg_docks_disabled,
    ROUND(AVG(num_scooters_available), 2) AS avg_scooters_available,
    ROUND(AVG(num_scooters_unavailable), 2) AS avg_scooters_unavailable,
    COUNT(*) AS snapshot_count
FROM base
GROUP BY station_id, snapshot_month --grouping by station and reporting month
ORDER BY snapshot_month DESC, station_id