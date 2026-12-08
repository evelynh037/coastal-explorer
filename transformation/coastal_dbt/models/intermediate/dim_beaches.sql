select
    beach_id::varchar as beach_id,
    name::varchar as name,
    city::varchar as city,
    state::varchar as state,
    try_to_double(lat::varchar) as latitude,
    try_to_double(lon::varchar) as longitude,
    try_to_double(radius_km::varchar) as radius_km,
    timezone::varchar as timezone,
    habitat::varchar as habitat,
    noaa_station::varchar as noaa_station,
    datum::varchar as datum,
    try_to_double(tide_threshold::varchar) as tide_threshold
from {{ ref('beaches') }}
