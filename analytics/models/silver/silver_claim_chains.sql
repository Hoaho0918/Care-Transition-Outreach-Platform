-- Evaluate claim chains (original, adjusted, reversed) and deduplicate confirming lines
WITH claim_events AS (
    SELECT
        event_id,
        source_record_id AS claim_id,
        member_key,
        encounter_id,
        event_type,
        event_time AS received_at,
        CAST(json_extract_string(payload_json, '$.service_date') AS DATE) AS service_date,
        COALESCE(json_extract_string(payload_json, '$.adjudication_status'), 'ACCEPTED') AS adjudication_status,
        COALESCE(json_extract_string(payload_json, '$.provider_id'), 'UNKNOWN_PROVIDER') AS provider_id,
        json_extract_string(payload_json, '$.reversal_reference') AS reversal_reference
    FROM {{ ref('stg_resolved_events') }}
    WHERE event_type IN ('CLAIM_VISIT', 'CLAIM_ADJUSTED', 'CLAIM_REVERSED')
      AND member_key IS NOT NULL
),
reversed_claims AS (
    SELECT DISTINCT COALESCE(reversal_reference, claim_id) AS reversed_claim_id
    FROM claim_events
    WHERE event_type = 'CLAIM_REVERSED'
),
net_valid_claims AS (
    SELECT
        c.member_key,
        c.encounter_id,
        c.claim_id,
        c.service_date,
        c.provider_id,
        c.received_at,
        c.adjudication_status
    FROM claim_events c
    LEFT JOIN reversed_claims r
      ON r.reversed_claim_id = c.claim_id
    WHERE c.event_type IN ('CLAIM_VISIT', 'CLAIM_ADJUSTED')
      AND r.reversed_claim_id IS NULL
      AND c.adjudication_status = 'ACCEPTED'
)
-- Collapse duplicate lines to one confirmation per (member_key, encounter_id, service_date, provider_id)
SELECT
    member_key,
    encounter_id,
    service_date,
    provider_id,
    MIN(received_at) AS first_confirmed_at,
    MIN(claim_id) AS representative_claim_id
FROM net_valid_claims
GROUP BY member_key, encounter_id, service_date, provider_id