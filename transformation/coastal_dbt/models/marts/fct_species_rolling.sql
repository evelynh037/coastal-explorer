with beach_as_of_dates as (
    select
        beach_id,
        convert_timezone(timezone, current_timestamp())::date as as_of_date
    from {{ ref('dim_beaches') }}
),

daily_counts as (
    select counts.*, beach_as_of_dates.as_of_date
    from {{ ref('int_species_daily_counts') }} as counts
    inner join beach_as_of_dates
        on beach_as_of_dates.beach_id = counts.beach_id
),

rolling_counts as (
    select
        beach_id,
        taxon_id,
        species_name,
        as_of_date,
        sum(iff(
            local_observation_date between dateadd(day, -6, as_of_date)
                and as_of_date,
            observation_count,
            0
        )) as observations_7d,
        sum(iff(
            local_observation_date between dateadd(day, -13, as_of_date)
                and as_of_date,
            observation_count,
            0
        )) as observations_14d,
        sum(iff(
            local_observation_date between dateadd(day, -29, as_of_date)
                and as_of_date,
            observation_count,
            0
        )) as observations_30d,
        sum(iff(
            local_observation_date between dateadd(day, -364, as_of_date)
                and as_of_date,
            observation_count,
            0
        )) as observations_365d,
        sum(iff(
            local_observation_date between dateadd(day, -13, as_of_date)
                and dateadd(day, -7, as_of_date),
            observation_count,
            0
        )) as observations_previous_7d,
        count(distinct iff(
            local_observation_date between dateadd(day, -364, as_of_date)
                and as_of_date,
            local_observation_date,
            null
        )) as active_days_365d,
        max(last_ingested_at) as last_ingested_at
    from daily_counts
    group by beach_id, taxon_id, species_name, as_of_date
),

observer_counts as (
    select
        observations.beach_id,
        observations.taxon_id,
        beach_as_of_dates.as_of_date,
        count(distinct iff(
            observations.local_observation_date between dateadd(day, -6, beach_as_of_dates.as_of_date)
                and beach_as_of_dates.as_of_date,
            observations.observer_id,
            null
        )) as observers_7d,
        count(distinct iff(
            observations.local_observation_date between dateadd(day, -364, beach_as_of_dates.as_of_date)
                and beach_as_of_dates.as_of_date,
            observations.observer_id,
            null
        )) as observers_365d
    from (
        select
            beach_id,
            taxon_id,
            observer_id,
            coalesce(
                convert_timezone(beach_timezone, time_observed_at)::date,
                observed_on
            ) as local_observation_date
        from {{ ref('int_beach_observations') }}
        where taxon_id is not null
    ) as observations
    inner join beach_as_of_dates
        on beach_as_of_dates.beach_id = observations.beach_id
    group by
        observations.beach_id,
        observations.taxon_id,
        beach_as_of_dates.as_of_date
)

select
    rolling_counts.beach_id,
    rolling_counts.taxon_id,
    rolling_counts.species_name,
    rolling_counts.as_of_date,
    rolling_counts.observations_7d,
    rolling_counts.observations_14d,
    rolling_counts.observations_30d,
    rolling_counts.observations_365d,
    rolling_counts.observations_previous_7d,
    rolling_counts.observations_7d - rolling_counts.observations_previous_7d as change_vs_previous_7d,
    coalesce(observer_counts.observers_7d, 0) as observers_7d,
    coalesce(observer_counts.observers_365d, 0) as observers_365d,
    rolling_counts.active_days_365d,
    rank() over (
        partition by rolling_counts.beach_id
        order by rolling_counts.observations_30d desc
    ) as rank_30d,
    rolling_counts.last_ingested_at
from rolling_counts
left join observer_counts
    on observer_counts.beach_id = rolling_counts.beach_id
    and observer_counts.taxon_id = rolling_counts.taxon_id
    and observer_counts.as_of_date = rolling_counts.as_of_date
where observations_365d > 0
