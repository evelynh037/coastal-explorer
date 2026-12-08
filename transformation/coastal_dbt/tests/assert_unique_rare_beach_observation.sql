select
    beach_id,
    observation_id
from {{ ref('fct_rare_species_sightings') }}
group by beach_id, observation_id
having count(*) > 1
