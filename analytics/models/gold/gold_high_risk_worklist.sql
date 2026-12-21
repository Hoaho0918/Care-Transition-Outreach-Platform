{{ config(materialized='table') }}

SELECT
    s.case_id AS alert_id,
    s.member_key,
    s.encounter_id,
    'HIGH_RISK_WORKLIST' AS alert_type,
    'BATCH_DAILY' AS source_pipeline,
    s.case_status AS status,
    s.evidence_status,
    s.discharge_time,
    COALESCE(g.outcome_class, s.outcome_class) AS outcome_class
FROM raw_stream_followup_case s
LEFT JOIN {{ ref('gold_followup_measure') }} g
  ON g.member_key = s.member_key
 AND g.encounter_id = s.encounter_id
WHERE s.case_status IN ('AWAITING_CLAIM', 'CLOSED_UNCONFIRMED')
  -- Skip encounters with an active real-time Output A task
  AND s.case_status NOT IN ('CASE_OPEN', 'ACTION_REQUIRED', 'ESCALATED', 'OUTREACH_OVERDUE', 'AWAITING_VISIT')
ORDER BY s.discharge_time ASC