{{ config(materialized='table') }}

SELECT
    discharge_cohort_month,
    CASE
        WHEN COUNT(*) FILTER (WHERE measurement_status = 'PROVISIONAL') > 0 THEN 'PROVISIONAL'
        WHEN COUNT(*) FILTER (WHERE measurement_status = 'RESTATED') > 0 THEN 'RESTATED'
        ELSE 'MATURE'
    END AS cohort_maturity_status,
    COUNT(*) AS index_discharges,
    COUNT(*) FILTER (WHERE outcome_class = 'FOLLOWUP_7D') AS confirmed_7d_count,
    COUNT(*) FILTER (WHERE outcome_class IN ('FOLLOWUP_7D', 'FOLLOWUP_8_14D')) AS confirmed_14d_count,
    COUNT(*) FILTER (WHERE outcome_class = 'READMITTED_BEFORE_FOLLOWUP') AS readmitted_count,
    COUNT(*) FILTER (WHERE outcome_class = 'UNCONFIRMED_IN_WINDOW') AS unconfirmed_count,
    -- Observed / lower-bound 7-day follow-up rate
    ROUND(
        100.0 * COUNT(*) FILTER (WHERE outcome_class = 'FOLLOWUP_7D') / NULLIF(COUNT(*), 0),
        2
    ) AS followup_7d_rate_pct,
    -- Provisional upper-bound 7-day rate (if all unconfirmed turn out positive)
    ROUND(
        100.0 * (
            COUNT(*) FILTER (WHERE outcome_class = 'FOLLOWUP_7D')
            + COUNT(*) FILTER (WHERE outcome_class = 'UNCONFIRMED_IN_WINDOW')
        ) / NULLIF(COUNT(*), 0),
        2
    ) AS followup_7d_upper_bound_pct,
    -- Claim-confirmation rate: share of all cases confirmed via claims
    ROUND(
        100.0 * COUNT(*) FILTER (WHERE confirmation_source = 'CLAIMS') / NULLIF(COUNT(*), 0),
        2
    ) AS claim_confirmation_rate_pct,
    MAX(as_of_date) AS as_of_date
FROM {{ ref('gold_followup_measure') }}
GROUP BY discharge_cohort_month
ORDER BY discharge_cohort_month DESC