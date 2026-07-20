-- patient_mews.sql
-- Rolling MEWS per patient: for each reading, average the reading-level
-- MEWS over that patient's recent readings, so we react to a TREND of
-- deterioration rather than a single noisy spike.

with scored as (
    select * from {{ ref('int_vitals_scored') }}
),

rolling as (
    select
        patient_id,
        room,
        reading_timestamp,
        heart_rate,
        blood_pressure_sys,
        oxygen_saturation,
        reading_mews,

        -- Window function: for each row, look at this patient's readings
        -- ordered by time, and average reading_mews over the current row
        -- plus the 4 preceding readings (a 5-reading rolling window).
        avg(reading_mews) over (
            partition by patient_id
            order by reading_timestamp
            rows between 4 preceding and current row
        ) as rolling_mews

    from scored
)

select * from rolling