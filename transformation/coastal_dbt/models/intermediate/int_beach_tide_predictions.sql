select
    beaches.beach_id || '::' || predictions.station_id || '::'
        || predictions.timestamp_utc::varchar as beach_station_timestamp_key,
    beaches.beach_id,
    beaches.name as beach_name,
    beaches.timezone as beach_timezone,
    predictions.station_id,
    predictions.timestamp_utc,
    predictions.tide_height_ft,
    predictions.datum,
    predictions.units,
    predictions.retrieved_at
from {{ ref('dim_beaches') }} as beaches
inner join {{ ref('stg_tide_predictions') }} as predictions
    on predictions.station_id = beaches.noaa_station
where predictions.timestamp_utc is not null
