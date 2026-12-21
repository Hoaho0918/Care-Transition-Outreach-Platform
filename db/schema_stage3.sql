-- Extend followup_case with Stage 3 evidence, risk, and operational fields
ALTER TABLE followup_case
    ADD COLUMN IF NOT EXISTS outcome_class VARCHAR(64),
    ADD COLUMN IF NOT EXISTS escalation_version INT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS scheduled_visit_date DATE,
    ADD COLUMN IF NOT EXISTS confirmed_service_date DATE,
    ADD COLUMN IF NOT EXISTS risk_rule_version VARCHAR(32),
    ADD COLUMN IF NOT EXISTS risk_assessed_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS risk_score NUMERIC(5,2),
    ADD COLUMN IF NOT EXISTS risk_reason_codes JSONB DEFAULT '[]'::jsonb,
    ADD COLUMN IF NOT EXISTS source_data_as_of TIMESTAMPTZ;

-- Real-time Outreach Tasks & Alerts (Output Type A)
CREATE TABLE IF NOT EXISTS outreach_task (
    task_id VARCHAR(64) PRIMARY KEY,
    case_id VARCHAR(64) NOT NULL REFERENCES followup_case(case_id),
    member_key VARCHAR(128) NOT NULL,
    encounter_id VARCHAR(128) NOT NULL,
    alert_type VARCHAR(64) NOT NULL DEFAULT 'OUTREACH_REQUIRED',
    rule_version VARCHAR(32) NOT NULL,
    status VARCHAR(64) NOT NULL,
    evidence_status VARCHAR(64) NOT NULL,
    priority NUMERIC(6,2) NOT NULL DEFAULT 0,
    reason_codes JSONB NOT NULL DEFAULT '[]'::jsonb,
    trigger_event_ids JSONB NOT NULL DEFAULT '[]'::jsonb,
    due_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (member_key, encounter_id, alert_type)
);

-- Append-only Alert History
CREATE TABLE IF NOT EXISTS alert_history (
    alert_history_id SERIAL PRIMARY KEY,
    task_id VARCHAR(64) NOT NULL REFERENCES outreach_task(task_id),
    case_id VARCHAR(64) NOT NULL,
    status VARCHAR(64) NOT NULL,
    evidence_status VARCHAR(64) NOT NULL,
    escalation_version INT NOT NULL DEFAULT 0,
    reason_codes JSONB NOT NULL DEFAULT '[]'::jsonb,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);