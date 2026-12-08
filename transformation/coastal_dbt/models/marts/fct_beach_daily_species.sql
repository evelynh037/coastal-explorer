select
    beach_id,
    observed_on as local_observation_date,
    count(distinct observation_id) as observation_count,
    count(distinct taxon_id) as species_count,
    count(distinct observer_id) as observer_count,
    max(retrieved_at) as last_ingested_at
from {{ ref('int_beach_observations') }}
group by beach_id, observed_on
