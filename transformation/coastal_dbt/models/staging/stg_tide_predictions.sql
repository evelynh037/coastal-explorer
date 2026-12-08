select
    station_id::varchar as station_id,
    try_to_timestamp_tz(timestamp_utc::varchar) as timestamp_utc,
    try_to_double(tide_height_ft::varchar) as tide_height_ft,
    datum::varchar as datum,
    units::varchar as units,
    source::varchar as source,
    try_to_timestamp_tz(retrieved_at::varchar) as retrieved_at
from {{ source('noaa', 'raw_tide_predictions') }}
