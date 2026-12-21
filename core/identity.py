from dataclasses import dataclass
from typing import Optional
import psycopg


@dataclass
class IdentityResolution:
    matched: bool
    member_key: Optional[str] = None
    quarantine_reason: Optional[str] = None  # "UNMATCHED" or "AMBIGUOUS"


def resolve_member_key(
    conn: psycopg.Connection,
    event_id: str,
    source_system: str,
    source_patient_id: str,
) -> IdentityResolution:
    """
    Resolves (source_system, source_patient_id) using active deterministic crosswalk links.
    Quarantines UNMATCHED (0 active links) or AMBIGUOUS (>1 active links) events.
    """
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT DISTINCT member_key
            FROM member_crosswalk
            WHERE source_system = %s
              AND source_patient_id = %s
              AND valid_to IS NULL
            """,
            (source_system, source_patient_id),
        )
        rows = cur.fetchall()

        if len(rows) == 1:
            return IdentityResolution(matched=True, member_key=rows[0][0])

        reason = "UNMATCHED" if len(rows) == 0 else "AMBIGUOUS"

        # Record in identity_quarantine if not already quarantined for this event
        cur.execute(
            """
            INSERT INTO identity_quarantine (event_id, source_system, source_patient_id, reason)
            SELECT %s, %s, %s, %s
            WHERE NOT EXISTS (
                SELECT 1 FROM identity_quarantine WHERE event_id = %s
            )
            """,
            (event_id, source_system, source_patient_id, reason, event_id),
        )
        return IdentityResolution(matched=False, quarantine_reason=reason)
