select
    beach_id,
    taxon_id,
    coalesce(common_name, scientific_name, taxon_id) as species_name,
    coalesce(
        convert_timezone(beach_timezone, time_observed_at)::date,
        observed_on
    ) as local_observation_date,
    count(distinct observation_id) as observation_count,
    count(distinct observer_id) as observer_count,
    max(retrieved_at) as last_ingested_at
from {{ ref('int_beach_observations') }}
where taxon_id is not null
group by
    beach_id,
    taxon_id,
    coalesce(common_name, scientific_name, taxon_id),
    coalesce(
        convert_timezone(beach_timezone, time_observed_at)::date,
        observed_on
    )
