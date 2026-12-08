select
    beach_id,
    local_measurement_date,
    datum
from {{ ref('fct_beach_daily_water_levels') }}
group by beach_id, local_measurement_date, datum
having count(*) > 1
