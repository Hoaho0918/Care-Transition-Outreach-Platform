-- Fails if stream (PostgreSQL followup_case) and batch (gold_followup_measure) diverge
SELECT
    s.member_key,
    s.encounter_id,
    s.case_status,
    s.outcome_class AS stream_outcome,
    g.outcome_class AS batch_outcome,
    s.confirmed_service_date AS stream_service_date,
    g.confirmed_service_date AS batch_service_date
FROM raw_stream_followup_case s
JOIN {{ ref('gold_followup_measure') }} g
  ON g.member_key = s.member_key
 AND g.encounter_id = s.encounter_id
WHERE s.eligibility_status = 'ELIGIBLE'
  AND s.case_status NOT IN ('INVALIDATED', 'DROPPED', 'CLOSED_REFUSED')
  AND (
      s.confirmed_service_date IS DISTINCT FROM g.confirmed_service_date
      OR (
          s.outcome_class IS NOT NULL
          AND s.outcome_class != g.outcome_class
      )
  )
