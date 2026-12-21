import random
from datetime import datetime, timedelta, timezone
import psycopg

from core.case_rebuild import process_event_transaction
from generators.synthetic_generators import (
    generate_adt_discharge_pair,
    generate_enrollment_event,
)
from schemas.canonical_event import CanonicalEvent, EventType, SourceSystem

DB_DSN = "postgresql://care_admin:care_dev_password@localhost:5432/care_transition"


def _reset_and_seed_crosswalk(conn: psycopg.Connection) -> None:
    """Clears operational tables and seeds deterministic crosswalk links."""
    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute(
                """
                TRUNCATE TABLE
                    case_history,
                    followup_case,
                    identity_quarantine,
                    enrollment,
                    member_crosswalk,
                    event_log,
                    inbox
                RESTART IDENTITY CASCADE
                """
            )
            # Matched eligible member & matched non-member
            cur.execute(
                """
                INSERT INTO member_crosswalk (
                    source_system, source_patient_id, member_key, link_reason, confidence
                )
                VALUES
                    ('HIE', 'PAT-ELIG-1', 'MEM-1001', 'exact_mrn', 1.000),
                    ('enrollment', 'PAT-ELIG-1', 'MEM-1001', 'exact_ssn_dob', 1.000),
                    ('HIE', 'PAT-NONMEM-1', 'MEM-9999', 'exact_mrn', 1.000),
                    ('enrollment', 'PAT-NONMEM-1', 'MEM-9999', 'exact_ssn_dob', 1.000)
                """
            )
            # PAT-UNMATCHED-1 is intentionally omitted to test identity_quarantine


def _build_test_events() -> list[CanonicalEvent]:
    base = datetime(2026, 12, 1, 10, 0, tzinfo=timezone.utc)

    # 1. Eligible member: enrollment + admit + discharge + same-timestamp correction
    enr_elig = generate_enrollment_event("PAT-ELIG-1", is_enrolled=True, effective_date=base - timedelta(days=30))
    admit_elig, disch_elig = generate_adt_discharge_pair(
        "PAT-ELIG-1", "ENC-ELIG-1", base - timedelta(days=2), base
    )
    disch_corr = CanonicalEvent(
        event_id=CanonicalEvent.generate_event_id(
            SourceSystem.HIE.value, "ENC-ELIG-1-A08", EventType.DISCHARGE_CORRECTED.value, 2
        ),
        source_record_id="ENC-ELIG-1",
        source_system=SourceSystem.HIE,
        source_patient_id="PAT-ELIG-1",
        encounter_id="ENC-ELIG-1",
        event_type=EventType.DISCHARGE_CORRECTED,
        event_time=base + timedelta(hours=2),
        source_version=2,
        causation_id=disch_elig.event_id,
        payload={"hl7_type": "A08", "diagnosis_codes": ["I50.9"]},
    )

    # 2. Non-member (enrolled=False): discharge should be logged, case DROPPED
    enr_non = generate_enrollment_event("PAT-NONMEM-1", is_enrolled=False, effective_date=base - timedelta(days=30))
    _, disch_non = generate_adt_discharge_pair(
        "PAT-NONMEM-1", "ENC-NONMEM-1", base - timedelta(days=1), base
    )

    # 3. Unmatched patient: should be logged + quarantined, no case created
    _, disch_unmatched = generate_adt_discharge_pair(
        "PAT-UNMATCHED-1", "ENC-UNM-1", base - timedelta(days=1), base
    )

    return [enr_elig, admit_elig, disch_elig, disch_corr, enr_non, disch_non, disch_unmatched]


def _snapshot_cases(conn: psycopg.Connection) -> list[tuple]:
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT member_key, encounter_id, case_status, evidence_status,
                   eligibility_status, discharge_time, state_hash
            FROM followup_case
            ORDER BY member_key, encounter_id
            """
        )
        return cur.fetchall()


def test_stage2_shuffled_property() -> None:
    events = _build_test_events()
    baseline_snapshot = None

    with psycopg.connect(DB_DSN) as conn:
        for run_idx in range(5):
            _reset_and_seed_crosswalk(conn)

            # Shuffle event arrival order + inject a duplicate to test inbox idempotency
            shuffled = list(events)
            random.Random(42 + run_idx).shuffle(shuffled)
            shuffled.append(shuffled[0])

            for ev in shuffled:
                process_event_transaction(conn, ev)

            snap = _snapshot_cases(conn)
            if baseline_snapshot is None:
                baseline_snapshot = snap
            else:
                assert snap == baseline_snapshot, (
                    f"Run {run_idx} diverged from baseline!\nExpected: {baseline_snapshot}\nGot: {snap}"
                )

        # Verify contract assertions on final run
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM event_log")
            log_count = cur.fetchone()[0]
            assert log_count == len(events), f"Expected {len(events)} unique events in event_log, got {log_count}"

            cur.execute("SELECT reason FROM identity_quarantine WHERE source_patient_id = 'PAT-UNMATCHED-1'")
            q_row = cur.fetchone()
            assert q_row and q_row[0] == "UNMATCHED", "Unmatched patient was not quarantined!"

    by_member = {row[0]: row for row in baseline_snapshot}
    assert by_member["MEM-1001"][2] == "CASE_OPEN" and by_member["MEM-1001"][4] == "ELIGIBLE"
    assert by_member["MEM-9999"][2] == "DROPPED" and by_member["MEM-9999"][4] == "INELIGIBLE"

    print("PASS: 5 shuffled runs produced 100% identical followup_case state.")
    print("PASS: Inbox deduplicated duplicates, non-member was DROPPED, unmatched patient was QUARANTINED.")


if __name__ == "__main__":
    test_stage2_shuffled_property()
