-- Care-manager ownership, acknowledgment, and supervisor escalation fields
ALTER TABLE outreach_task
    ADD COLUMN IF NOT EXISTS owner VARCHAR(128),
    ADD COLUMN IF NOT EXISTS assigned_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS acknowledged_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS escalated_to VARCHAR(128);

CREATE INDEX IF NOT EXISTS idx_outreach_task_owner_status
    ON outreach_task (owner, status);

-- Audit log for care-manager dashboard/worklist views
CREATE TABLE IF NOT EXISTS dashboard_audit_log (
    audit_id SERIAL PRIMARY KEY,
    viewer_id VARCHAR(128) NOT NULL,
    action VARCHAR(64) NOT NULL,       -- e.g., VIEW_WORKLIST, VIEW_CASE, CLAIM_TASK, ACK_TASK
    case_id VARCHAR(64),
    viewed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);