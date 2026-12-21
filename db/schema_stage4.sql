-- Transactional Outbox for pointer-only notifications
CREATE TABLE IF NOT EXISTS outbox (
    notification_id VARCHAR(64) PRIMARY KEY,
    task_id VARCHAR(64) NOT NULL REFERENCES outreach_task(task_id),
    case_id VARCHAR(64) NOT NULL REFERENCES followup_case(case_id),
    notification_type VARCHAR(64) NOT NULL,   -- e.g., OUTREACH_CREATED, ESCALATION
    escalation_version INT NOT NULL DEFAULT 0,
    status VARCHAR(32) NOT NULL DEFAULT 'PENDING', -- PENDING, SENDING, SENT, FAILED
    payload JSONB NOT NULL,                   -- pointer-only: {"case_id": ..., "link": ...}
    attempts INT NOT NULL DEFAULT 0,
    next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    provider_ref VARCHAR(128),
    last_error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    sent_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_outbox_pending
    ON outbox (status, next_attempt_at)
    WHERE status IN ('PENDING', 'FAILED');