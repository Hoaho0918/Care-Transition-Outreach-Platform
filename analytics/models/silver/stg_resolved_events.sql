-- Resolve member_key via active deterministic crosswalk links and keep latest revision per source record
WITH ranked_revisions AS (
    SELECT
        e.*,
        mc.member_key,
        ROW_NUMBER() OVER (
            PARTITION BY e.source_system, e.source_record_id
            ORDER BY e.source_version DESC, COALESCE(e.source_sequence, -1) DESC, e.ingested_at DESC, e.event_id DESC
        ) AS rev_rank
    FROM raw_bronze_events e
    LEFT JOIN raw_member_crosswalk mc
      ON mc.source_system = e.source_system
     AND mc.source_patient_id = e.source_patient_id
     AND mc.valid_to IS NULL
)
SELECT
    event_id,
    source_record_id,
    source_system,
    source_patient_id,
    member_key,
    encounter_id,
    event_type,
    event_time,
    ingested_at,
    causation_id,
    payload_json
FROM ranked_revisions
WHERE rev_rank = 1