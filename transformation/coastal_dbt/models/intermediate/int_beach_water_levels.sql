select
    beaches.beach_id || '::' || levels.station_id || '::'
        || levels.timestamp_utc::varchar as beach_station_timestamp_key,
    beaches.beach_id,
    beaches.name as beach_name,
    beaches.timezone as beach_timezone,
    levels.station_id,
    levels.timestamp_utc,
    levels.water_level_ft,
    levels.sigma_ft,
    levels.flags,
    levels.quality,
    levels.datum,
    levels.units,
    levels.retrieved_at
from {{ ref('dim_beaches') }} as beaches
inner join {{ ref('stg_water_levels') }} as levels
    on levels.station_id = beaches.noaa_station
where levels.timestamp_utc is not null
