with timed_observations as (
    select
        observation_beach_key,
        observation_id,
        beach_id,
        noaa_station,
        beach_timezone,
        observed_on,
        time_observed_at,
        taxon_id,
        scientific_name,
        common_name,
        observer_id,
        latitude,
        longitude,
        source_url
    from {{ ref('int_beach_observations') }}
    where time_observed_at is not null
      and noaa_station is not null
),

nearby_measurements as (
    select
        observations.observation_beach_key,
        observations.observation_id,
        observations.beach_id,
        observations.noaa_station as station_id,
        observations.observed_on,
        observations.time_observed_at,
        observations.taxon_id,
        observations.scientific_name,
        observations.common_name,
        observations.observer_id,
        observations.latitude,
        observations.longitude,
        observations.source_url,
        levels.timestamp_utc as measured_at_utc,
        levels.water_level_ft,
        levels.datum,
        abs(datediff(
            'second',
            observations.time_observed_at,
            levels.timestamp_utc
        )) as time_difference_seconds,
        row_number() over (
            partition by observations.observation_beach_key
            order by abs(datediff(
                'second',
                observations.time_observed_at,
                levels.timestamp_utc
            ))
        ) as measurement_rank
    from timed_observations as observations
    inner join {{ ref('int_beach_water_levels') }} as levels
        on levels.beach_id = observations.beach_id
        and levels.station_id = observations.noaa_station
        and levels.datum = 'MLLW'
        and abs(datediff(
            'second',
            observations.time_observed_at,
            levels.timestamp_utc
        )) <= 1800
)

select
    observation_beach_key,
    observation_id,
    beach_id,
    station_id,
    observed_on,
    time_observed_at,
    measured_at_utc,
    time_difference_seconds,
    water_level_ft,
    datum,
    taxon_id,
    scientific_name,
    common_name,
    observer_id,
    latitude,
    longitude,
    source_url
from nearby_measurements
where measurement_rank = 1
