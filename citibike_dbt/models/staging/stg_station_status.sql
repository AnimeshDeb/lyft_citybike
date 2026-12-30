{#


This creates the staging layer, which sits on top of raw tables

{{config(materialized='view')}} tells dbt to save this as a lioghtweight database view
instead of duplicating all your raw rows into a new physical table

The simply SELECT * proves that dbt can read the "Raw Data" table in public and build a 
new view inside the analytics schema. This schema is defined in profiles.yml which is hidden.

{{(source(...)}} automatically translates to public."Raw Data" using the 
sources.yml file that was just verified.

#}

{{config(materialized='view')}}

with source as (

select *
from  {{ source('citibike_raw', 'raw_station_status') }}

),

cleaned as (

    select station_id,

    -- Bike & dock counts (replace NULLs with 0)
        coalesce(num_bikes_available, 0) as num_bikes_available,
        coalesce(num_ebikes_available, 0) as num_ebikes_available,
        coalesce(num_bikes_disabled, 0) as num_bikes_disabled,
        coalesce(num_docks_available, 0) as num_docks_available,
        coalesce(num_docks_disabled, 0) as num_docks_disabled,

        -- Scooter counts (rename typo & handle NULLs)
        coalesce(num_scooters_available, 0) as num_scooters_available,
        coalesce(num_unscooters_available, 0) as num_scooters_unavailable,
        -- converting to true/false from 1/0
        (is_installed=1) as is_installed,
        (is_renting=1) as is_renting,
        (is_returning=1) as is_returning,

        --converting unix epoch to timestamptz

        case 
            when last_reported>86400 then to_timestamp(last_reported)
            else null 
        end as last_reported_at,
        ingestion_timestamp as ingested_at
    from source 

)

select *
from cleaned

