with localized as (
    select
        beach_id,
        beach_name,
        beach_timezone,
        station_id,
        convert_timezone(beach_timezone, timestamp_utc)::date
            as local_prediction_date,
        tide_height_ft,
        datum,
        units,
        retrieved_at
    from {{ ref('int_beach_tide_predictions') }}
)

select
    beach_id,
    beach_name,
    beach_timezone,
    station_id,
    local_prediction_date,
    datum,
    units,
    count(*) as hourly_prediction_count,
    min(tide_height_ft) as lowest_predicted_tide_ft,
    max(tide_height_ft) as highest_predicted_tide_ft,
    avg(tide_height_ft) as average_predicted_tide_ft,
    max(retrieved_at) as last_ingested_at
from localized
group by
    beach_id,
    beach_name,
    beach_timezone,
    station_id,
    local_prediction_date,
    datum,
    units
