import hashlib
import json
from datetime import datetime, timedelta
from typing import List, Optional, Tuple

import psycopg

from core.eligibility import apply_enrollment_event
from core.identity import resolve_member_key
from core.ordering import order_events
from core.state_machine import DerivedCaseState, derive_episode_state
from schemas.canonical_event import CanonicalEvent, EventType, SourceSystem


def _advisory_lock_key(member_key: str) -> int:
    """Converts member_key into a signed 64-bit integer for pg_advisory_xact_lock."""
    digest = hashlib.sha256(member_key.encode("utf-8")).digest()
    return int.from_bytes(digest[:8], byteorder="big", signed=True)


def _rows_to_canonical_events(rows: list[tuple]) -> List[CanonicalEvent]:
    events: List[CanonicalEvent] = []
    for r in rows:
        events.append(
            CanonicalEvent(
                event_id=r[0],
                source_record_id=r[1],
                source_system=SourceSystem(r[2]),
                source_patient_id=r[3],
                encounter_id=r[4],
                event_type=EventType(r[5]),
                event_time=r[6],
                ingested_at=r[7],
                source_version=r[8],
                source_sequence=r[9],
                causation_id=r[10],
                correlation_id=r[11],
                payload=r[12] if isinstance(r[12], dict) else json.loads(r[12]),
            )
        )
    return events


def _load_member_episode_events(
    conn: psycopg.Connection,
    member_key: str,
    encounter_id: str,
) -> Tuple[List[CanonicalEvent], List[CanonicalEvent]]:
    """
    Loads:
    1) All event_log rows for this member + encounter (plus ENROLLMENT_CHANGE events).
    2) Prior ADMIT/DISCHARGE events for this member across other encounters (for 180d Risk Rule v1).
    """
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
        episode_rows = cur.fetchall()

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
              AND e.encounter_id != %s
              AND e.event_type IN ('ADMIT', 'DISCHARGE')
              AND e.superseded_by IS NULL
            """,
            (member_key, encounter_id),
        )
        prior_rows = cur.fetchall()

    return _rows_to_canonical_events(episode_rows), _rows_to_canonical_events(prior_rows)


def _upsert_outreach_task(
    conn: psycopg.Connection,
    case_id: str,
    member_key: str,
    encounter_id: str,
    state: DerivedCaseState,
    outreach_due_at: Optional[datetime],
) -> None:
    """
    Upserts the OUTREACH_REQUIRED task in outreach_task and appends alert_history on changes.
    """
    alert_type = "OUTREACH_REQUIRED"
    task_id = hashlib.sha256(f"{member_key}:{encounter_id}:{alert_type}".encode("utf-8")).hexdigest()[:32]

    reason_codes = state.risk.risk_reason_codes if state.risk else []
    rule_version = state.risk.risk_rule_version if state.risk else "v1.0"
    priority = round((state.risk.risk_score if state.risk else 0.0) + (state.escalation_version * 10.0), 2)

    with conn.cursor() as cur:
        cur.execute(
            "SELECT status, evidence_status, escalation_version FROM outreach_task WHERE task_id = %s",
            (task_id,),
        )
        existing_task = cur.fetchone()

        # Do not create a brand-new task if not high risk / dropped / invalidated
        if existing_task is None and not state.needs_outreach_task:
            return
        def _enqueue_outbox_notification(
            cur: psycopg.Cursor,
            task_id: str,
            case_id: str,
            notification_type: str,
            escalation_version: int,
            ) -> None:
            """
            Inserts a pointer-only notification into the outbox inside the active case transaction.
            notification_id = hash(alert_id, notification_type, escalation_version).
            """
            notification_id = hashlib.sha256(
                f"{task_id}:{notification_type}:{escalation_version}".encode("utf-8")
                ).hexdigest()[:32]

            pointer_payload = {
                "case_id": case_id,
                "link": f"/cases/{case_id}",
                "escalation_version": escalation_version,}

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
        if (
            existing_task is None
            or existing_task[0] != state.case_status
            or existing_task[1] != state.evidence_status
            or existing_task[2] != state.escalation_version
        ):
            cur.execute(
                """
                INSERT INTO outreach_task (
                    task_id, case_id, member_key, encounter_id, alert_type,
                    rule_version, status, evidence_status, escalation_version, priority,
                    reason_codes, trigger_event_ids, due_at, updated_at
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb, %s::jsonb, %s, NOW())
                ON CONFLICT (task_id) DO UPDATE SET
                    status = EXCLUDED.status,
                    evidence_status = EXCLUDED.evidence_status,
                    escalation_version = EXCLUDED.escalation_version,
                    priority = EXCLUDED.priority,
                    reason_codes = EXCLUDED.reason_codes,
                    trigger_event_ids = EXCLUDED.trigger_event_ids,
                    due_at = EXCLUDED.due_at,
                    updated_at = NOW()
                """,
                (
                    task_id,
                    case_id,
                    member_key,
                    encounter_id,
                    alert_type,
                    rule_version,
                    state.case_status,
                    state.evidence_status,
                    state.escalation_version,
                    priority,
                    json.dumps(reason_codes),
                    json.dumps(state.trigger_event_ids),
                    outreach_due_at,
                ),
            )

            cur.execute(
                """
                INSERT INTO alert_history (
                    task_id, case_id, status, evidence_status, escalation_version, reason_codes
                )
                VALUES (%s, %s, %s, %s, %s, %s::jsonb)
                """,
                (
                    task_id,
                    case_id,
                    state.case_status,
                    state.evidence_status,
                    state.escalation_version,
                    json.dumps(reason_codes),
                ),
            )

            active_alert_statuses = {
                "CASE_OPEN",
                "ACTION_REQUIRED",
                "ESCALATED",
                "OUTREACH_OVERDUE",
                "AWAITING_VISIT",
            }
            if state.case_status in active_alert_statuses:
                if existing_task is None:
                    _enqueue_outbox_notification(
                        cur, task_id, case_id, "OUTREACH_CREATED", state.escalation_version
                    )
                elif state.escalation_version > existing_task[2]:
                    _enqueue_outbox_notification(
                        cur, task_id, case_id, "ESCALATION", state.escalation_version
                    )


def _rebuild_encounter_case(
    conn: psycopg.Connection,
    member_key: str,
    encounter_id: str,
    fallback_time: datetime,
    fallback_event_id: str,
) -> None:
    """Orders all events for an encounter, derives state, and upserts case, history, and task."""
    raw_events, prior_events = _load_member_episode_events(conn, member_key, encounter_id)
    ordering_result = order_events(raw_events)

    if ordering_result.superseded_by_map:
        with conn.cursor() as cur:
            for loser_id, winner_id in ordering_result.superseded_by_map.items():
                cur.execute(
                    "UPDATE event_log SET superseded_by = %s WHERE event_id = %s",
                    (winner_id, loser_id),
                )

    state = derive_episode_state(ordering_result.ordered_events, prior_events)

    if state.discharge_time is None and state.case_status == "PENDING":
        return  # e.g., ADMIT arrived before DISCHARGE

    outreach_due_at = state.discharge_time + timedelta(hours=48) if state.discharge_time else None
    followup_target_at = state.discharge_time + timedelta(days=7) if state.discharge_time else None

    state_payload = {
        "case_status": state.case_status,
        "evidence_status": state.evidence_status,
        "eligibility_status": state.eligibility_status,
        "outcome_class": state.outcome_class,
        "escalation_version": state.escalation_version,
        "discharge_time": state.discharge_time.isoformat() if state.discharge_time else None,
        "scheduled_visit_date": state.scheduled_visit_date.isoformat() if state.scheduled_visit_date else None,
        "confirmed_service_date": state.confirmed_service_date.isoformat() if state.confirmed_service_date else None,
    }
    state_hash = hashlib.sha256(json.dumps(state_payload, sort_keys=True).encode("utf-8")).hexdigest()
    case_id = hashlib.sha256(f"{member_key}:{encounter_id}".encode("utf-8")).hexdigest()[:32]

    with conn.cursor() as cur:
        cur.execute("SELECT state_hash FROM followup_case WHERE case_id = %s", (case_id,))
        existing = cur.fetchone()

        if existing is None or existing[0] != state_hash:
            cur.execute(
                """
                INSERT INTO followup_case (
                    case_id, member_key, encounter_id, case_status, evidence_status,
                    eligibility_status, outcome_class, escalation_version,
                    discharge_time, outreach_due_at, followup_target_at,
                    scheduled_visit_date, confirmed_service_date,
                    risk_rule_version, risk_assessed_at, risk_score,
                    risk_reason_codes, source_data_as_of, state_hash, updated_at
                )
                VALUES (
                    %s, %s, %s, %s, %s,
                    %s, %s, %s,
                    %s, %s, %s,
                    %s, %s,
                    %s, %s, %s,
                    %s::jsonb, %s, %s, NOW()
                )
                ON CONFLICT (case_id) DO UPDATE SET
                    case_status = EXCLUDED.case_status,
                    evidence_status = EXCLUDED.evidence_status,
                    eligibility_status = EXCLUDED.eligibility_status,
                    outcome_class = EXCLUDED.outcome_class,
                    escalation_version = EXCLUDED.escalation_version,
                    discharge_time = EXCLUDED.discharge_time,
                    outreach_due_at = EXCLUDED.outreach_due_at,
                    followup_target_at = EXCLUDED.followup_target_at,
                    scheduled_visit_date = EXCLUDED.scheduled_visit_date,
                    confirmed_service_date = EXCLUDED.confirmed_service_date,
                    risk_rule_version = EXCLUDED.risk_rule_version,
                    risk_assessed_at = EXCLUDED.risk_assessed_at,
                    risk_score = EXCLUDED.risk_score,
                    risk_reason_codes = EXCLUDED.risk_reason_codes,
                    source_data_as_of = EXCLUDED.source_data_as_of,
                    state_hash = EXCLUDED.state_hash,
                    updated_at = NOW()
                """,
                (
                    case_id,
                    member_key,
                    encounter_id,
                    state.case_status,
                    state.evidence_status,
                    state.eligibility_status,
                    state.outcome_class,
                    state.escalation_version,
                    state.discharge_time,
                    outreach_due_at,
                    followup_target_at,
                    state.scheduled_visit_date,
                    state.confirmed_service_date,
                    state.risk.risk_rule_version if state.risk else None,
                    datetime.now(state.discharge_time.tzinfo) if state.discharge_time else None,
                    state.risk.risk_score if state.risk else None,
                    json.dumps(state.risk.risk_reason_codes if state.risk else []),
                    state.risk.source_data_as_of if state.risk else None,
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
                    encounter_id,
                    state.case_status,
                    state.evidence_status,
                    state.discharge_time or fallback_time,
                    state.trigger_event_id or fallback_event_id,
                ),
            )

    _upsert_outreach_task(conn, case_id, member_key, encounter_id, state, outreach_due_at)


def process_event_transaction(conn: psycopg.Connection, ev: CanonicalEvent) -> bool:
    """
    Executes the single-transaction case write path:
    inbox -> event_log -> identity match -> advisory lock -> two-stage order -> rebuild, task & diff.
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
                return False

            # 2. Append to immutable event_log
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
            return True

        member_key = identity.member_key

        # 4. Member-level serialization via PostgreSQL advisory lock
        with conn.cursor() as cur:
            cur.execute("SELECT pg_advisory_xact_lock(%s)", (_advisory_lock_key(member_key),))

        # 5. Rebuild affected encounter(s)
        if ev.event_type == EventType.ENROLLMENT_CHANGE:
            apply_enrollment_event(conn, member_key, ev.payload)
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT DISTINCT e.encounter_id
                    FROM event_log e
                    JOIN member_crosswalk mc
                      ON mc.source_system = e.source_system
                     AND mc.source_patient_id = e.source_patient_id
                     AND mc.valid_to IS NULL
                    WHERE mc.member_key = %s
                      AND e.event_type != 'ENROLLMENT_CHANGE'
                    """,
                    (member_key,),
                )
                enc_ids = [row[0] for row in cur.fetchall()]
            for enc_id in enc_ids:
                _rebuild_encounter_case(conn, member_key, enc_id, ev.event_time, ev.event_id)
        else:
            _rebuild_encounter_case(conn, member_key, ev.encounter_id, ev.event_time, ev.event_id)

    return True
