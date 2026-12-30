{{config(materialized='table')}}


WITH year_month AS (

SELECT *,  CONCAT(EXTRACT(YEAR FROM ingested_at), '-',EXTRACT(MONTH FROM ingested_at))  AS  yr_mo
FROM {{ref('stg_station_status')}}


),

aggregated_stats as (


    SELECT station_id,
    sum(num_bikes_available) as num_bikes_available,
    sum(num_ebikes_available) as num_ebikes_available,
    sum(num_bikes_disabled) as num_bikes_disabled,
    sum(num_docks_available) as num_docks_available,
    sum(num_docks_disabled) as num_docks_disabled,
    sum(num_scooters_available) as num_scooters_available,
    sum(num_scooters_unavailable) as num_scooters_unavailable,
    max(yr_mo) as yr_mo
    FROM year_month
    where is_installed=TRUE and is_renting =TRUE and is_returning=TRUE
    group by station_id
    
)
SELECT *
FROM aggregated_stats