select
    observation_beach_key,
    time_difference_seconds
from {{ ref('int_species_tide_matched') }}
where time_difference_seconds < 0
   or time_difference_seconds > 1800
