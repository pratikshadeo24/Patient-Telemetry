-- int_vitals_scored.sql
-- Score each individual reading against MEWS-style thresholds.
-- Each vital contributes points; higher points = more dangerous deviation.
-- Thresholds here are simplified for the project, not clinically validated.

with vitals as (
    select * from {{ ref('stg_vitals') }}
),

scored as (
    select
        patient_id,
        room,
        reading_timestamp,
        heart_rate,
        blood_pressure_sys,
        oxygen_saturation,

        -- Heart rate: normal ~50-100. Score rises as it deviates.
        case
            when heart_rate <= 40 then 3
            when heart_rate between 41 and 50 then 1
            when heart_rate between 51 and 100 then 0
            when heart_rate between 101 and 110 then 1
            when heart_rate between 111 and 129 then 2
            when heart_rate >= 130 then 3
            else 3
        end as hr_score,

        -- Systolic BP: both very low and very high are dangerous.
        case
            when blood_pressure_sys <= 70 then 3
            when blood_pressure_sys between 71 and 80 then 2
            when blood_pressure_sys between 81 and 100 then 1
            when blood_pressure_sys between 101 and 199 then 0
            when blood_pressure_sys >= 200 then 2
            else 3
        end as bp_score,

        -- Oxygen saturation: lower is worse. Below 90 is a real emergency.
        case
            when oxygen_saturation < 85 then 3
            when oxygen_saturation between 85 and 89 then 2
            when oxygen_saturation between 90 and 93 then 1
            when oxygen_saturation >= 94 then 0
            else 3
        end as spo2_score

    from vitals
),

total as (
    select
        *,
        (hr_score + bp_score + spo2_score) as reading_mews
    from scored
)

select * from total