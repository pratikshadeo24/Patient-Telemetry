-- stg_vitals.sql
-- Staging layer: a clean, typed, 1:1 view of RAW_VITALS.
-- Only cleaning and casting here. No business logic — that lives in marts.

with source as (
    select * from {{ source('staging', 'raw_vitals') }}
),

cleaned as (
    select
        patient_id,
        heart_rate,
        blood_pressure_sys,
        oxygen_saturation,
        room,
        -- reading_ts is already TIMESTAMP_TZ from our table definition,
        -- but we alias it clearly and make the intent explicit.
        reading_ts as reading_timestamp
    from source
    -- Guard against any completely empty rows sneaking through.
    where patient_id is not null
)

select * from cleaned