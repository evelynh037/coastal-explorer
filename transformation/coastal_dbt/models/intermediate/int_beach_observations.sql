with observations as (
    select *
    from {{ ref('stg_species_observations') }}
    where observed_on is not null
      and latitude is not null
      and longitude is not null
      and coalesce(obscured, false) = false
      and coalesce(geoprivacy, 'open') <> 'obscured'
),

flattened_membership as (
    select
        observations.observation_id,
        flattened.value::varchar as beach_id,
        observations.observed_on,
        observations.time_observed_at,
        observations.latitude,
        observations.longitude,
        observations.positional_accuracy_m,
        observations.observer_id,
        observations.taxon_id,
        observations.scientific_name,
        observations.common_name,
        observations.photo_url,
        observations.photo_license,
        observations.photo_attribution,
        observations.source_url,
        observations.retrieved_at
    from observations,
        lateral flatten(input => observations.matched_beach_ids) as flattened
),

beach_membership as (
    select
        flattened_membership.*,
        beaches.noaa_station,
        beaches.timezone as beach_timezone
    from flattened_membership
    inner join {{ ref('dim_beaches') }} as beaches
        on beaches.beach_id = flattened_membership.beach_id
)

select
    observation_id || '::' || beach_id as observation_beach_key,
    observation_id,
    beach_id,
    noaa_station,
    beach_timezone,
    observed_on,
    time_observed_at,
    latitude,
    longitude,
    positional_accuracy_m,
    observer_id,
    taxon_id,
    scientific_name,
    common_name,
    photo_url,
    photo_license,
    photo_attribution,
    source_url,
    retrieved_at
from beach_membership
