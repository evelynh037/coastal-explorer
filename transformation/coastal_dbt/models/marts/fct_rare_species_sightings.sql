with beach_species_frequency as (
    select
        beach_id,
        taxon_id,
        species_name,
        as_of_date,
        observations_365d,
        count(*) over (partition by beach_id) as baseline_species_count,
        row_number() over (
            partition by beach_id
            order by observations_365d, taxon_id
        ) as local_frequency_rank
    from {{ ref('fct_species_rolling') }}
    where observations_365d >= 3
),

eligible_uncommon_species as (
    select *
    from beach_species_frequency
    where baseline_species_count >= 10
      and local_frequency_rank <= greatest(1, ceil(baseline_species_count * 0.10))
),

recent_sightings as (
    select
        observations.*,
        coalesce(
            convert_timezone(
                observations.beach_timezone,
                observations.time_observed_at
            )::date,
            observations.observed_on
        ) as local_observation_date,
        convert_timezone(
            observations.beach_timezone,
            current_timestamp()
        )::date as as_of_date
    from {{ ref('int_beach_observations') }} as observations
)

select
    sightings.beach_id,
    sightings.observation_id,
    sightings.taxon_id,
    sightings.common_name,
    sightings.scientific_name,
    sightings.observed_on,
    sightings.time_observed_at,
    sightings.latitude,
    sightings.longitude,
    sightings.positional_accuracy_m,
    sightings.photo_url,
    sightings.photo_license,
    sightings.photo_attribution,
    sightings.source_url,
    frequency.observations_365d as local_observations_365d,
    frequency.baseline_species_count,
    frequency.local_frequency_rank,
    frequency.as_of_date,
    sightings.retrieved_at as last_ingested_at
from recent_sightings as sightings
inner join eligible_uncommon_species as frequency
    on frequency.beach_id = sightings.beach_id
    and frequency.taxon_id = sightings.taxon_id
    and frequency.as_of_date = sightings.as_of_date
where sightings.latitude is not null
  and sightings.longitude is not null
  and sightings.local_observation_date between dateadd(day, -29, sightings.as_of_date)
      and sightings.as_of_date
