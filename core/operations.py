from typing import List, Optional
import psycopg


def assign_task_owner(
    conn: psycopg.Connection,
    task_id: str,
    owner: str,
    daily_cap: int = 25,
) -> bool:
    """
    Assigns one owner to an outreach task if unassigned and under the care manager's daily cap.
    Returns True if assigned, False if already owned or cap reached.
    """
    with conn.transaction():
        with conn.cursor() as cur:
            # Check daily cap for this care manager
            cur.execute(
                """
                SELECT COUNT(*)
                FROM outreach_task
                WHERE owner = %s
                  AND assigned_at::date = CURRENT_DATE
                  AND status NOT IN ('RESOLVED', 'CLOSED_REFUSED', 'CLOSED_READMITTED', 'INVALIDATED', 'DROPPED')
                """,
                (owner,),
            )
            (current_count,) = cur.fetchone()
            if current_count >= daily_cap:
                return False

            cur.execute(
                """
                UPDATE outreach_task
                SET owner = %s,
                    assigned_at = NOW(),
                    updated_at = NOW()
                WHERE task_id = %s
                  AND owner IS NULL
                RETURNING task_id
                """,
                (owner, task_id),
            )
            assigned = cur.fetchone() is not None

            if assigned:
                cur.execute(
                    """
                    INSERT INTO dashboard_audit_log (viewer_id, action, case_id)
                    SELECT %s, 'CLAIM_TASK', case_id FROM outreach_task WHERE task_id = %s
                    """,
                    (owner, task_id),
                )
            return assigned


def acknowledge_task(
    conn: psycopg.Connection,
    task_id: str,
    owner: str,
) -> bool:
    """
    Records acknowledgment timestamp for the task's assigned owner.
    """
    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE outreach_task
                SET acknowledged_at = COALESCE(acknowledged_at, NOW()),
                    updated_at = NOW()
                WHERE task_id = %s
                  AND owner = %s
                RETURNING case_id
                """,
                (task_id, owner),
            )
            row = cur.fetchone()
            if row is None:
                return False

            cur.execute(
                """
                INSERT INTO dashboard_audit_log (viewer_id, action, case_id)
                VALUES (%s, 'ACK_TASK', %s)
                """,
                (owner, row),
            )
            return True


def get_care_manager_worklist(
    conn: psycopg.Connection,
    viewer_id: str,
    owner: Optional[str] = None,
    limit: int = 50,
) -> List[tuple]:
    """
    Returns prioritized open outreach tasks and logs the worklist view.
    """
    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO dashboard_audit_log (viewer_id, action)
                VALUES (%s, 'VIEW_WORKLIST')
                """,
                (viewer_id,),
            )

            if owner is not None:
                cur.execute(
                    """
                    SELECT task_id, case_id, member_key, encounter_id, status,
                           evidence_status, priority, owner, acknowledged_at, due_at
                    FROM outreach_task
                    WHERE owner = %s
                      AND status IN ('CASE_OPEN', 'ACTION_REQUIRED', 'ESCALATED', 'OUTREACH_OVERDUE', 'AWAITING_VISIT')
                    ORDER BY priority DESC, due_at ASC NULLS LAST
                    LIMIT %s
                    """,
                    (owner, limit),
                )
            else:
                cur.execute(
                    """
                    SELECT task_id, case_id, member_key, encounter_id, status,
                           evidence_status, priority, owner, acknowledged_at, due_at
                    FROM outreach_task
                    WHERE status IN ('CASE_OPEN', 'ACTION_REQUIRED', 'ESCALATED', 'OUTREACH_OVERDUE', 'AWAITING_VISIT')
                    ORDER BY priority DESC, due_at ASC NULLS LAST
                    LIMIT %s
                    """,
                    (limit,),
                )
            return cur.fetchall()