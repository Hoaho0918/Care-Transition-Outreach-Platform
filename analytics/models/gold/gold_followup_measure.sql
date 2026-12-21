{{ config(materialized='table') }}

WITH discharges AS (
    SELECT
        member_key,
        encounter_id,
        event_time AS discharge_time,
        CAST(event_time AS DATE) AS discharge_date,
        DATE_TRUNC('month', CAST(event_time AS DATE)) AS discharge_cohort_month
    FROM {{ ref('stg_resolved_events') }}
    WHERE event_type IN ('DISCHARGE', 'DISCHARGE_CORRECTED')
      AND member_key IS NOT NULL
),
cancelled_discharges AS (
    SELECT DISTINCT member_key, encounter_id
    FROM {{ ref('stg_resolved_events') }}
    WHERE event_type = 'DISCHARGE_CANCELLED'
),
readmissions AS (
    SELECT
        member_key,
        encounter_id,
        MIN(CAST(event_time AS DATE)) AS readmit_date
    FROM {{ ref('stg_resolved_events') }}
    WHERE event_type = 'READMIT'
    GROUP BY member_key, encounter_id
),
provider_attendance AS (
    SELECT
        member_key,
        encounter_id,
        MIN(COALESCE(CAST(json_extract_string(payload_json, '$.service_date') AS DATE), CAST(event_time AS DATE))) AS service_date,
        MIN(event_time) AS confirmed_at
    FROM {{ ref('stg_resolved_events') }}
    WHERE event_type = 'PROVIDER_APPT_ATTENDED'
      AND member_key IS NOT NULL
    GROUP BY member_key, encounter_id
),
claim_confirmations AS (
    SELECT
        member_key,
        encounter_id,
        MIN(service_date) AS service_date,
        MIN(first_confirmed_at) AS confirmed_at
    FROM {{ ref('silver_claim_chains') }}
    GROUP BY member_key, encounter_id
),
index_episodes AS (
    SELECT
        d.member_key,
        d.encounter_id,
        d.discharge_time,
        d.discharge_date,
        d.discharge_cohort_month,
        -- Simulated 7-day window + 30-day claims-lag percentile
        d.discharge_date + INTERVAL '37 days' AS claims_maturity_date,
        COALESCE(c.service_date, p.service_date) AS confirmed_service_date,
        CASE
            WHEN c.service_date IS NOT NULL AND p.service_date IS NOT NULL THEN
                CASE WHEN c.service_date <= p.service_date THEN 'CLAIMS' ELSE 'PROVIDER_FEED' END
            WHEN c.service_date IS NOT NULL THEN 'CLAIMS'
            WHEN p.service_date IS NOT NULL THEN 'PROVIDER_FEED'
            ELSE NULL
        END AS confirmation_source,
        COALESCE(c.confirmed_at, p.confirmed_at) AS confirmed_at,
        r.readmit_date
    FROM discharges d
    LEFT JOIN cancelled_discharges cd
      ON cd.member_key = d.member_key AND cd.encounter_id = d.encounter_id
    LEFT JOIN claim_confirmations c
      ON c.member_key = d.member_key AND c.encounter_id = d.encounter_id
    LEFT JOIN provider_attendance p
      ON p.member_key = d.member_key AND p.encounter_id = d.encounter_id
    LEFT JOIN readmissions r
      ON r.member_key = d.member_key AND r.encounter_id = d.encounter_id
    WHERE cd.encounter_id IS NULL
)
SELECT
    member_key,
    encounter_id,
    discharge_cohort_month,
    discharge_date,
    discharge_time,
    7 AS followup_window_days,
    CAST(claims_maturity_date AS DATE) AS claims_maturity_date,
    confirmed_service_date,
    confirmation_source,
    CASE
        WHEN readmit_date IS NOT NULL
         AND (confirmed_service_date IS NULL OR readmit_date < confirmed_service_date)
            THEN 'READMITTED_BEFORE_FOLLOWUP'
        WHEN confirmed_service_date IS NOT NULL
         AND DATE_DIFF('day', discharge_date, confirmed_service_date) <= 7
            THEN 'FOLLOWUP_7D'
        WHEN confirmed_service_date IS NOT NULL
         AND DATE_DIFF('day', discharge_date, confirmed_service_date) <= 14
            THEN 'FOLLOWUP_8_14D'
        WHEN confirmed_service_date IS NOT NULL
            THEN 'FOLLOWUP_LATE'
        WHEN CURRENT_DATE >= CAST(claims_maturity_date AS DATE)
            THEN 'NO_FOLLOWUP_OBSERVED'
        ELSE 'UNCONFIRMED_IN_WINDOW'
    END AS outcome_class,
    CASE
        WHEN CURRENT_DATE < CAST(claims_maturity_date AS DATE) THEN 'PROVISIONAL'
        WHEN confirmed_at IS NOT NULL AND CAST(confirmed_at AS DATE) > CAST(claims_maturity_date AS DATE)
            THEN 'RESTATED'
        ELSE 'MATURE'
    END AS measurement_status,
    CURRENT_DATE AS as_of_date
FROM index_episodes