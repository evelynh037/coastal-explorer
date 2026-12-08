with localized as (
    select
        beach_id,
        beach_name,
        beach_timezone,
        station_id,
        convert_timezone(beach_timezone, timestamp_utc)::date
            as local_measurement_date,
        water_level_ft,
        datum,
        units,
        retrieved_at
    from {{ ref('int_beach_water_levels') }}
)

select
    beach_id,
    beach_name,
    beach_timezone,
    station_id,
    local_measurement_date,
    datum,
    units,
    count(*) as measurement_count,
    min(water_level_ft) as lowest_measured_water_level_ft,
    max(water_level_ft) as highest_measured_water_level_ft,
    avg(water_level_ft) as average_measured_water_level_ft,
    max(retrieved_at) as last_ingested_at
from localized
group by
    beach_id,
    beach_name,
    beach_timezone,
    station_id,
    local_measurement_date,
    datum,
    units
