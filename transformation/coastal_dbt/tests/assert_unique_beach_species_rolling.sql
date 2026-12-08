select
    beach_id,
    taxon_id,
    as_of_date
from {{ ref('fct_species_rolling') }}
group by beach_id, taxon_id, as_of_date
having count(*) > 1
