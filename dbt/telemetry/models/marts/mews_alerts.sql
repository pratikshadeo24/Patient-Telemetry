-- mews_alerts.sql
-- Gold layer: only readings where the rolling MEWS crosses the escalation
-- threshold. This is the "who needs attention" view — the actionable output
-- of the whole vitals pipeline.

with mews as (
    select * from {{ ref('patient_mews') }}
),

alerts as (
    select
        patient_id,
        room,
        reading_timestamp,
        heart_rate,
        blood_pressure_sys,
        oxygen_saturation,
        reading_mews,
        rolling_mews,
        -- A simple severity label, useful for a dashboard.
        case
            when rolling_mews >= 7 then 'CRITICAL'
            when rolling_mews >= 5 then 'HIGH'
        end as alert_level
    from mews
    -- 5 is the common MEWS escalation threshold.
    where rolling_mews >= 3
)

select * from alerts