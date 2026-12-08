select
    station_id::varchar as station_id,
    try_to_timestamp_tz(timestamp_utc::varchar) as timestamp_utc,
    try_to_double(water_level_ft::varchar) as water_level_ft,
    try_to_double(sigma_ft::varchar) as sigma_ft,
    flags::varchar as flags,
    quality::varchar as quality,
    datum::varchar as datum,
    units::varchar as units,
    source::varchar as source,
    try_to_timestamp_tz(retrieved_at::varchar) as retrieved_at
from {{ source('noaa', 'raw_water_levels') }}
