select
    beach_id,
    local_observation_date
from {{ ref('fct_beach_daily_species') }}
group by beach_id, local_observation_date
having count(*) > 1
