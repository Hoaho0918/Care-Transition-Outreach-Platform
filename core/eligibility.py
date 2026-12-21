from datetime import date, datetime
import psycopg


def apply_enrollment_event(
    conn: psycopg.Connection,
    member_key: str,
    payload: dict,
) -> None:
    """
    Upserts coverage periods from an ENROLLMENT_CHANGE event payload.
    """
    effective_date = date.fromisoformat(payload["effective_date"])
    term_raw = payload.get("termination_date")
    termination_date = date.fromisoformat(term_raw) if term_raw else None
    recorded_date = date.fromisoformat(payload.get("recorded_date", date.today().isoformat()))
    is_active = bool(payload.get("enrolled", True))

    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO enrollment (
                member_key, effective_date, termination_date, recorded_date, is_active
            )
            VALUES (%s, %s, %s, %s, %s)
            """,
            (member_key, effective_date, termination_date, recorded_date, is_active),
        )


def is_member_eligible_on_date(
    conn: psycopg.Connection,
    member_key: str,
    discharge_time: datetime,
) -> bool:
    """
    Evaluates member eligibility as of the discharge date.
    Returns True if an active enrollment record covers discharge_date.
    """
    discharge_date = discharge_time.date()
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT 1
            FROM enrollment
            WHERE member_key = %s
              AND is_active = TRUE
              AND effective_date <= %s
              AND (termination_date IS NULL OR termination_date >= %s)
            ORDER BY recorded_date DESC, enrollment_id DESC
            LIMIT 1
            """,
            (member_key, discharge_date, discharge_date),
        )
        return cur.fetchone() is not None