-- 1. Transactional Inbox for idempotent event ingestion
CREATE TABLE IF NOT EXISTS inbox (
    event_id VARCHAR(64) PRIMARY KEY,
    received_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 2. Immutable Append-Only Event Log (truth)
CREATE TABLE IF NOT EXISTS event_log (
    event_id VARCHAR(64) PRIMARY KEY,
    source_record_id VARCHAR(128) NOT NULL,
    source_system VARCHAR(32) NOT NULL,
    source_patient_id VARCHAR(128) NOT NULL,
    encounter_id VARCHAR(128) NOT NULL,
    event_type VARCHAR(64) NOT NULL,
    event_time TIMESTAMPTZ NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL,
    time_precision VARCHAR(16) NOT NULL DEFAULT 'timestamp',
    source_version INT NOT NULL DEFAULT 1,
    source_sequence BIGINT,
    causation_id VARCHAR(64),
    correlation_id VARCHAR(64),
    payload JSONB NOT NULL,
    superseded_by VARCHAR(64),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_event_log_source_patient
    ON event_log (source_system, source_patient_id, event_time);
CREATE INDEX IF NOT EXISTS idx_event_log_source_record
    ON event_log (source_system, source_record_id);
CREATE INDEX IF NOT EXISTS idx_event_log_encounter
    ON event_log (encounter_id);

-- 3. Deterministic Master Patient Index (MPI) Crosswalk
CREATE TABLE IF NOT EXISTS member_crosswalk (
    crosswalk_id SERIAL PRIMARY KEY,
    source_system VARCHAR(32) NOT NULL,
    source_patient_id VARCHAR(128) NOT NULL,
    member_key VARCHAR(128) NOT NULL,
    valid_from TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    valid_to TIMESTAMPTZ,
    link_reason VARCHAR(128) NOT NULL,
    confidence NUMERIC(4,3) NOT NULL,
    UNIQUE (source_system, source_patient_id, member_key, valid_from)
);

CREATE INDEX IF NOT EXISTS idx_crosswalk_lookup
    ON member_crosswalk (source_system, source_patient_id)
    WHERE valid_to IS NULL;

-- 4. Quarantine for Unmatched or Ambiguous Member Matches
CREATE TABLE IF NOT EXISTS identity_quarantine (
    quarantine_id SERIAL PRIMARY KEY,
    event_id VARCHAR(64) NOT NULL REFERENCES event_log(event_id),
    source_system VARCHAR(32) NOT NULL,
    source_patient_id VARCHAR(128) NOT NULL,
    reason VARCHAR(64) NOT NULL, -- UNMATCHED, AMBIGUOUS
    resolution_state VARCHAR(32) NOT NULL DEFAULT 'OPEN',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 5. Member Enrollment / Coverage Periods
CREATE TABLE IF NOT EXISTS enrollment (
    enrollment_id SERIAL PRIMARY KEY,
    member_key VARCHAR(128) NOT NULL,
    effective_date DATE NOT NULL,
    termination_date DATE,
    recorded_date DATE NOT NULL,
    is_active BOOLEAN NOT NULL DEFAULT TRUE
);

CREATE INDEX IF NOT EXISTS idx_enrollment_member_dates
    ON enrollment (member_key, effective_date, termination_date);

-- 6. Derived Follow-Up Case State & History
CREATE TABLE IF NOT EXISTS followup_case (
    case_id VARCHAR(64) PRIMARY KEY,
    member_key VARCHAR(128) NOT NULL,
    encounter_id VARCHAR(128) NOT NULL,
    case_status VARCHAR(64) NOT NULL,
    evidence_status VARCHAR(64) NOT NULL,
    eligibility_status VARCHAR(32) NOT NULL,
    discharge_time TIMESTAMPTZ,
    outreach_due_at TIMESTAMPTZ,
    followup_target_at TIMESTAMPTZ,
    state_hash VARCHAR(64) NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (member_key, encounter_id)
);

CREATE TABLE IF NOT EXISTS case_history (
    history_id SERIAL PRIMARY KEY,
    case_id VARCHAR(64) NOT NULL REFERENCES followup_case(case_id),
    member_key VARCHAR(128) NOT NULL,
    encounter_id VARCHAR(128) NOT NULL,
    case_status VARCHAR(64) NOT NULL,
    evidence_status VARCHAR(64) NOT NULL,
    valid_time TIMESTAMPTZ NOT NULL,
    recorded_time TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    trigger_event_id VARCHAR(64) NOT NULL
);