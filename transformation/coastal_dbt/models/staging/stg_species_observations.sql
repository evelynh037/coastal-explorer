with source as (
    select * from {{ source('inaturalist', 'raw_species_observations') }}
),

normalized as (
    select
        observation_id::varchar as observation_id,
        try_to_date(observed_on::varchar) as observed_on,
        try_to_timestamp_tz(time_observed_at::varchar) as time_observed_at,
        try_to_timestamp_tz(updated_at::varchar) as source_updated_at,
        try_to_double(latitude::varchar) as latitude,
        try_to_double(longitude::varchar) as longitude,
        try_to_double(positional_accuracy_m::varchar) as positional_accuracy_m,
        geoprivacy::varchar as geoprivacy,
        try_to_boolean(obscured::varchar) as obscured,
        quality_grade::varchar as quality_grade,
        user_id::varchar as observer_id,
        user_login::varchar as observer_login,
        taxon_id::varchar as taxon_id,
        taxon_name::varchar as scientific_name,
        taxon_common_name::varchar as common_name,
        taxon_rank::varchar as taxon_rank,
        try_parse_json(taxon_ancestor_ids::varchar) as taxon_ancestor_ids,
        photo_url::varchar as photo_url,
        photo_license::varchar as photo_license,
        photo_attribution::varchar as photo_attribution,
        try_parse_json(matched_beach_ids::varchar) as matched_beach_ids,
        source_url::varchar as source_url,
        try_to_timestamp_tz(retrieved_at::varchar) as retrieved_at
    from source
)

select * from normalized
