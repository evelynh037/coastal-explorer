select
    beach_id,
    local_prediction_date,
    datum
from {{ ref('fct_beach_daily_tide_predictions') }}
group by beach_id, local_prediction_date, datum
having count(*) > 1
