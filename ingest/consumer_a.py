import hashlib
import json
from datetime import datetime, timedelta, timezone
from typing import List, Optional, Tuple

import psycopg

from core.eligibility import apply_enrollment_event, is_member_eligible_on_date
from core.identity import resolve_member_key
from core.ordering import order_events
from schemas.canonical_event import CanonicalEvent, EventType, SourceSystem


def _advisory_lock_key(member_key: str) -> int:
    """Converts member_key into a signed 64-bit integer for pg_advisory_xact_lock."""
    digest = hashlib.sha256(member_key.encode("utf-8")).digest()
    return int.from_bytes(digest[:8], byteorder="big", signed=True)


def _derive_case_state(
    conn: psycopg.Connection,
    member_key: str,
    encounter_id: str,
    ordered_events: List[CanonicalEvent],
) -> Tuple[str, str, str, Optional[datetime], Optional[str]]:
    """
    Pure function deriving (case_status, evidence_status, eligibility_status, discharge_time, trigger_event_id)
    from the ordered event log for an episode.
    """
    case_status = "PENDING"
    evidence_status = "NO_EVIDENCE"
    eligibility_status = "UNKNOWN"
    discharge_time: Optional[datetime] = None
    trigger_event_id: Optional[str] = None

    for ev in ordered_events:
        trigger_event_id = ev.event_id

        if ev.event_type == EventType.ENROLLMENT_CHANGE:
            apply_enrollment_event(conn, member_key, ev.payload)

        elif ev.event_type in (EventType.DISCHARGE, EventType.DISCHARGE_CORRECTED):
            discharge_time = ev.event_time
            if is_member_eligible_on_date(conn, member_key, discharge_time):
                eligibility_status = "ELIGIBLE"
                case_status = "CASE_OPEN"
            else:
                eligibility_status = "INELIGIBLE"
                case_status = "DROPPED"

        elif ev.event_type == EventType.DISCHARGE_CANCELLED:
            case_status = "INVALIDATED"

        elif ev.event_type == EventType.READMIT:
            if case_status not in ("DROPPED", "INVALIDATED"):
                case_status = "CLOSED_READMITTED"

    return case_status, evidence_status, eligibility_status, discharge_time, trigger_event_id


def _load_member_episode_events(
    conn: psycopg.Connection,
    member_key: str,
    encounter_id: str,
) -> List[CanonicalEvent]:
    """Loads all event_log rows linked to member_key for this encounter (plus enrollment events)."""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT e.event_id, e.source_record_id, e.source_system, e.source_patient_id,
                   e.encounter_id, e.event_type, e.event_time, e.ingested_at,
                   e.source_version, e.source_sequence, e.causation_id, e.correlation_id, e.payload
            FROM event_log e
            JOIN member_crosswalk mc
              ON mc.source_system = e.source_system
             AND mc.source_patient_id = e.source_patient_id
             AND mc.valid_to IS NULL
            WHERE mc.member_key = %s
              AND (e.encounter_id = %s OR e.event_type = 'ENROLLMENT_CHANGE')
            """,
            (member_key, encounter_id),
        )
        rows = cur.fetchall()

    events: List[CanonicalEvent] = []
    for r in rows:
        events.append(
            CanonicalEvent(
                event_id=r,
                source_record_id=r[6],
                source_system=SourceSystem(r[7]),
                source_patient_id=r[8],
                encounter_id=r[9],
                event_type=EventType(r[2]),
                event_time=r[10],
                ingested_at=r[11],
                source_version=r[1],
                source_sequence=r[12],
                causation_id=r[13],
                correlation_id=r[14],
                payload=r[15] if isinstance(r[15], dict) else json.loads(r[15]),
            )
        )
    return events


def process_event_transaction(conn: psycopg.Connection, ev: CanonicalEvent) -> bool:
    """
    Executes the single-transaction case write path:
    inbox -> event_log -> identity match -> advisory lock -> two-stage order -> rebuild & diff.
    Returns True if newly processed, False if skipped as an inbox duplicate.
    """
    with conn.transaction():
        with conn.cursor() as cur:
            # 1. Inbox de-duplication
            cur.execute(
                """
                INSERT INTO inbox (event_id)
                VALUES (%s)
                ON CONFLICT (event_id) DO NOTHING
                RETURNING event_id
                """,
                (ev.event_id,),
            )
            if cur.fetchone() is None:
                return False  # Already processed

            # 2. Append to immutable event_log (including non-members / unmatched)
            time_precision = ev.payload.get("time_precision", "timestamp")
            cur.execute(
                """
                INSERT INTO event_log (
                    event_id, source_record_id, source_system, source_patient_id,
                    encounter_id, event_type, event_time, ingested_at, time_precision,
                    source_version, source_sequence, causation_id, correlation_id, payload
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb)
                """,
                (
                    ev.event_id,
                    ev.source_record_id,
                    ev.source_system.value,
                    ev.source_patient_id,
                    ev.encounter_id,
                    ev.event_type.value,
                    ev.event_time,
                    ev.ingested_at,
                    time_precision,
                    ev.source_version,
                    ev.source_sequence,
                    ev.causation_id,
                    ev.correlation_id,
                    json.dumps(ev.payload),
                ),
            )

        # 3. Deterministic MPI resolution
        identity = resolve_member_key(
            conn, ev.event_id, ev.source_system.value, ev.source_patient_id
        )
        if not identity.matched or not identity.member_key:
            return True  # Stored in event_log & quarantined; no case built

        member_key = identity.member_key

        # 4. Member-level serialization via PostgreSQL advisory lock
        with conn.cursor() as cur:
            cur.execute("SELECT pg_advisory_xact_lock(%s)", (_advisory_lock_key(member_key),))

        # 5. Load episode events & apply two-stage ordering
        raw_events = _load_member_episode_events(conn, member_key, ev.encounter_id)
        ordering_result = order_events(raw_events)

        # Record superseded revisions in event_log
        if ordering_result.superseded_by_map:
            with conn.cursor() as cur:
                for loser_id, winner_id in ordering_result.superseded_by_map.items():
                    cur.execute(
                        "UPDATE event_log SET superseded_by = %s WHERE event_id = %s",
                        (winner_id, loser_id),
                    )

        # 6. Derive case state
        if ev.event_type == EventType.ENROLLMENT_CHANGE:
            # Apply enrollment directly; full episode replay is triggered on discharges
            apply_enrollment_event(conn, member_key, ev.payload)
            return True

        case_status, evidence_status, eligibility_status, discharge_time, trigger_id = (
            _derive_case_state(conn, member_key, ev.encounter_id, ordering_result.ordered_events)
        )

        if discharge_time is None and case_status == "PENDING":
            return True  # e.g., ADMIT arrived before DISCHARGE

        outreach_due_at = discharge_time + timedelta(hours=48) if discharge_time else None
        followup_target_at = discharge_time + timedelta(days=7) if discharge_time else None

        state_payload = {
            "case_status": case_status,
            "evidence_status": evidence_status,
            "eligibility_status": eligibility_status,
            "discharge_time": discharge_time.isoformat() if discharge_time else None,
        }
        state_hash = hashlib.sha256(json.dumps(state_payload, sort_keys=True).encode("utf-8")).hexdigest()
        case_id = hashlib.sha256(f"{member_key}:{ev.encounter_id}".encode("utf-8")).hexdigest()[:32]

        # 7. Diff against stored state; upsert followup_case and append case_history on change
        with conn.cursor() as cur:
            cur.execute("SELECT state_hash FROM followup_case WHERE case_id = %s", (case_id,))
            existing = cur.fetchone()

            if existing is None or existing != state_hash:
                cur.execute(
                    """
                    INSERT INTO followup_case (
                        case_id, member_key, encounter_id, case_status, evidence_status,
                        eligibility_status, discharge_time, outreach_due_at, followup_target_at,
                        state_hash, updated_at
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NOW())
                    ON CONFLICT (case_id) DO UPDATE SET
                        case_status = EXCLUDED.case_status,
                        evidence_status = EXCLUDED.evidence_status,
                        eligibility_status = EXCLUDED.eligibility_status,
                        discharge_time = EXCLUDED.discharge_time,
                        outreach_due_at = EXCLUDED.outreach_due_at,
                        followup_target_at = EXCLUDED.followup_target_at,
                        state_hash = EXCLUDED.state_hash,
                        updated_at = NOW()
                    """,
                    (
                        case_id,
                        member_key,
                        ev.encounter_id,
                        case_status,
                        evidence_status,
                        eligibility_status,
                        discharge_time,
                        outreach_due_at,
                        followup_target_at,
                        state_hash,
                    ),
                )

                cur.execute(
                    """
                    INSERT INTO case_history (
                        case_id, member_key, encounter_id, case_status,
                        evidence_status, valid_time, trigger_event_id
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s)
                    """,
                    (
                        case_id,
                        member_key,
                        ev.encounter_id,
                        case_status,
                        evidence_status,
                        discharge_time or ev.event_time,
                        trigger_id or ev.event_id,
                    ),
                )

    return True