import hashlib
import json
from datetime import datetime, timedelta, timezone
from typing import Optional

import psycopg


def _enqueue_escalation_outbox(
    cur: psycopg.Cursor,
    task_id: str,
    case_id: str,
    escalation_version: int,
) -> None:
    notification_type = "ESCALATION"
    notification_id = hashlib.sha256(
        f"{task_id}:{notification_type}:{escalation_version}".encode("utf-8")
    ).hexdigest()[:32]

    pointer_payload = {
        "case_id": case_id,
        "link": f"/cases/{case_id}",
    }

    cur.execute(
        """
        INSERT INTO outbox (
            notification_id, task_id, case_id, notification_type,
            escalation_version, status, payload
        )
        VALUES (%s, %s, %s, %s, %s, 'PENDING', %s::jsonb)
        ON CONFLICT (notification_id) DO NOTHING
        """,
        (
            notification_id,
            task_id,
            case_id,
            notification_type,
            escalation_version,
            json.dumps(pointer_payload),
        ),
    )


class SweepWorker:
    def __init__(
        self,
        db_dsn: str = "postgresql://care_admin:care_dev_password@localhost:5432/care_transition",
        unack_escalation_hours: int = 12,
        case_unconfirmed_close_after_days: int = 30,
        supervisor_id: str = "SUPERVISOR-1",
    ) -> None:
        self.db_dsn = db_dsn
        self.unack_escalation_hours = unack_escalation_hours
        self.case_unconfirmed_close_after_days = case_unconfirmed_close_after_days
        self.supervisor_id = supervisor_id

    def run_sweep(
        self,
        conn: psycopg.Connection,
        as_of: Optional[datetime] = None,
    ) -> dict[str, int]:
        """
        Executes one deterministic sweep pass as of `as_of` (defaults to NOW() UTC).
        Returns counts of transitions performed per category.
        """
        now = as_of or datetime.now(timezone.utc)
        counts = {
            "outreach_overdue": 0,
            "unack_escalated": 0,
            "awaiting_claim": 0,
            "closed_unconfirmed": 0,
        }

        # 1. CASE_OPEN past outreach_due_at -> OUTREACH_OVERDUE + escalation
        with conn.transaction():
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT fc.case_id, fc.member_key, fc.encounter_id,
                           fc.evidence_status, fc.escalation_version, ot.task_id
                    FROM followup_case fc
                    JOIN outreach_task ot
                      ON ot.case_id = fc.case_id
                     AND ot.alert_type = 'OUTREACH_REQUIRED'
                    WHERE fc.case_status = 'CASE_OPEN'
                      AND fc.outreach_due_at IS NOT NULL
                      AND fc.outreach_due_at <= %s
                    FOR UPDATE OF fc, ot SKIP LOCKED
                    """,
                    (now,),
                )
                overdue_rows = cur.fetchall()

                for case_id, member_key, encounter_id, ev_status, esc_ver, task_id in overdue_rows:
                    new_esc = esc_ver + 1
                    cur.execute(
                        """
                        UPDATE followup_case
                        SET case_status = 'OUTREACH_OVERDUE',
                            escalation_version = %s,
                            updated_at = NOW()
                        WHERE case_id = %s
                        """,
                        (new_esc, case_id),
                    )
                    cur.execute(
                        """
                        UPDATE outreach_task
                        SET status = 'OUTREACH_OVERDUE',
                            escalation_version = %s,
                            escalated_to = %s,
                            updated_at = NOW()
                        WHERE task_id = %s
                        """,
                        (new_esc, self.supervisor_id, task_id),
                    )
                    cur.execute(
                        """
                        INSERT INTO case_history (
                            case_id, member_key, encounter_id, case_status,
                            evidence_status, valid_time, trigger_event_id
                        )
                        VALUES (%s, %s, %s, 'OUTREACH_OVERDUE', %s, %s, %s)
                        """,
                        (case_id, member_key, encounter_id, ev_status, now, f"SWEEP-OVERDUE-{new_esc}"),
                    )
                    cur.execute(
                        """
                        INSERT INTO alert_history (
                            task_id, case_id, status, evidence_status, escalation_version, reason_codes
                        )
                        VALUES (%s, %s, 'OUTREACH_OVERDUE', %s, %s, '["OUTREACH_OVERDUE"]'::jsonb)
                        """,
                        (task_id, case_id, ev_status, new_esc),
                    )
                    _enqueue_escalation_outbox(cur, task_id, case_id, new_esc)
                    counts["outreach_overdue"] += 1

        # 2. Assigned but unacknowledged tasks past SLA -> escalate to supervisor
        unack_cutoff = now - timedelta(hours=self.unack_escalation_hours)
        with conn.transaction():
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT ot.task_id, ot.case_id, ot.status, ot.evidence_status, ot.escalation_version
                    FROM outreach_task ot
                    WHERE ot.owner IS NOT NULL
                      AND ot.acknowledged_at IS NULL
                      AND ot.escalated_to IS NULL
                      AND ot.assigned_at <= %s
                      AND ot.status IN ('CASE_OPEN', 'ACTION_REQUIRED', 'OUTREACH_OVERDUE')
                    FOR UPDATE SKIP LOCKED
                    """,
                    (unack_cutoff,),
                )
                unack_rows = cur.fetchall()

                for task_id, case_id, status, ev_status, esc_ver in unack_rows:
                    new_esc = esc_ver + 1
                    cur.execute(
                        """
                        UPDATE followup_case
                        SET escalation_version = %s,
                            updated_at = NOW()
                        WHERE case_id = %s
                        """,
                        (new_esc, case_id),
                    )
                    cur.execute(
                        """
                        UPDATE outreach_task
                        SET escalation_version = %s,
                            escalated_to = %s,
                            updated_at = NOW()
                        WHERE task_id = %s
                        """,
                        (new_esc, self.supervisor_id, task_id),
                    )
                    cur.execute(
                        """
                        INSERT INTO alert_history (
                            task_id, case_id, status, evidence_status, escalation_version, reason_codes
                        )
                        VALUES (%s, %s, %s, %s, %s, '["UNACKNOWLEDGED_SLA"]'::jsonb)
                        """,
                        (task_id, case_id, status, ev_status, new_esc),
                    )
                    _enqueue_escalation_outbox(cur, task_id, case_id, new_esc)
                    counts["unack_escalated"] += 1

        # 3. AWAITING_VISIT whose scheduled_visit_date has passed -> AWAITING_CLAIM (no alert)
        with conn.transaction():
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT case_id, member_key, encounter_id, evidence_status
                    FROM followup_case
                    WHERE case_status = 'AWAITING_VISIT'
                      AND scheduled_visit_date IS NOT NULL
                      AND scheduled_visit_date < %s
                    FOR UPDATE SKIP LOCKED
                    """,
                    (now.date(),),
                )
                awaiting_rows = cur.fetchall()

                for case_id, member_key, encounter_id, ev_status in awaiting_rows:
                    cur.execute(
                        """
                        UPDATE followup_case
                        SET case_status = 'AWAITING_CLAIM',
                            updated_at = NOW()
                        WHERE case_id = %s
                        """,
                        (case_id,),
                    )
                    cur.execute(
                        """
                        UPDATE outreach_task
                        SET status = 'AWAITING_CLAIM',
                            updated_at = NOW()
                        WHERE case_id = %s
                        """,
                        (case_id,),
                    )
                    cur.execute(
                        """
                        INSERT INTO case_history (
                            case_id, member_key, encounter_id, case_status,
                            evidence_status, valid_time, trigger_event_id
                        )
                        VALUES (%s, %s, %s, 'AWAITING_CLAIM', %s, %s, 'SWEEP-AWAITING-CLAIM')
                        """,
                        (case_id, member_key, encounter_id, ev_status, now),
                    )
                    counts["awaiting_claim"] += 1

        # 4. AWAITING_CLAIM past case_unconfirmed_close_after_days -> CLOSED_UNCONFIRMED
        close_cutoff = now - timedelta(days=self.case_unconfirmed_close_after_days)
        with conn.transaction():
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT case_id, member_key, encounter_id, evidence_status
                    FROM followup_case
                    WHERE case_status = 'AWAITING_CLAIM'
                      AND discharge_time <= %s
                    FOR UPDATE SKIP LOCKED
                    """,
                    (close_cutoff,),
                )
                close_rows = cur.fetchall()

                for case_id, member_key, encounter_id, ev_status in close_rows:
                    cur.execute(
                        """
                        UPDATE followup_case
                        SET case_status = 'CLOSED_UNCONFIRMED',
                            updated_at = NOW()
                        WHERE case_id = %s
                        """,
                        (case_id,),
                    )
                    cur.execute(
                        """
                        UPDATE outreach_task
                        SET status = 'CLOSED_UNCONFIRMED',
                            updated_at = NOW()
                        WHERE case_id = %s
                        """,
                        (case_id,),
                    )
                    cur.execute(
                        """
                        INSERT INTO case_history (
                            case_id, member_key, encounter_id, case_status,
                            evidence_status, valid_time, trigger_event_id
                        )
                        VALUES (%s, %s, %s, 'CLOSED_UNCONFIRMED', %s, %s, 'SWEEP-CLOSE-UNCONFIRMED')
                        """,
                        (case_id, member_key, encounter_id, ev_status, now),
                    )
                    counts["closed_unconfirmed"] += 1

        return counts