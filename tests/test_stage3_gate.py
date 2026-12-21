from datetime import datetime, timedelta, timezone
import psycopg

from core.case_rebuild import process_event_transaction
from generators.synthetic_generators import (
    generate_adt_discharge_pair,
    generate_enrollment_event,
    generate_lagging_claim,
)
from schemas.canonical_event import CanonicalEvent, EventType, SourceSystem

DB_DSN = "postgresql://care_admin:care_dev_password@localhost:5432/care_transition"


def _reset_and_seed(conn: psycopg.Connection) -> None:
    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute(
                """
                TRUNCATE TABLE
                    alert_history,
                    outreach_task,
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
            cur.execute(
                """
                INSERT INTO member_crosswalk (
                    source_system, source_patient_id, member_key, link_reason, confidence
                )
                VALUES
                    ('HIE', 'PAT-S1', 'MEM-S1', 'exact_mrn', 1.000),
                    ('enrollment', 'PAT-S1', 'MEM-S1', 'exact_ssn_dob', 1.000),
                    ('outreach', 'PAT-S1', 'MEM-S1', 'exact_mrn', 1.000),
                    ('claims', 'PAT-S1', 'MEM-S1', 'exact_ssn_dob', 1.000),

                    ('HIE', 'PAT-S2', 'MEM-S2', 'exact_mrn', 1.000),
                    ('enrollment', 'PAT-S2', 'MEM-S2', 'exact_ssn_dob', 1.000),
                    ('outreach', 'PAT-S2', 'MEM-S2', 'exact_mrn', 1.000),
                    ('provider_feed', 'PAT-S2', 'MEM-S2', 'exact_mrn', 1.000),

                    ('HIE', 'PAT-S3', 'MEM-S3', 'exact_mrn', 1.000),
                    ('enrollment', 'PAT-S3', 'MEM-S3', 'exact_ssn_dob', 1.000),
                    ('claims', 'PAT-S3', 'MEM-S3', 'exact_ssn_dob', 1.000),

                    ('HIE', 'PAT-NONMEM', 'MEM-NONMEM', 'exact_mrn', 1.000),
                    ('enrollment', 'PAT-NONMEM', 'MEM-NONMEM', 'exact_ssn_dob', 1.000),

                    -- Intentionally ambiguous: two active member_keys for PAT-AMBIG
                    ('HIE', 'PAT-AMBIG', 'MEM-AMB-A', 'fuzzy_name_dob', 0.850),
                    ('HIE', 'PAT-AMBIG', 'MEM-AMB-B', 'fuzzy_name_dob', 0.850),

                    ('HIE', 'PAT-S5', 'MEM-S5', 'exact_mrn', 1.000),
                    ('enrollment', 'PAT-S5', 'MEM-S5', 'exact_ssn_dob', 1.000)
                """
            )


def _fetch_case_and_task(conn: psycopg.Connection, member_key: str, encounter_id: str):
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT case_status, evidence_status, outcome_class, escalation_version
            FROM followup_case
            WHERE member_key = %s AND encounter_id = %s
            """,
            (member_key, encounter_id),
        )
        case_row = cur.fetchone()

        cur.execute(
            """
            SELECT COUNT(*), MAX(status), MAX(evidence_status)
            FROM outreach_task
            WHERE member_key = %s AND encounter_id = %s
            """,
            (member_key, encounter_id),
        )
        task_row = cur.fetchone()
    return case_row, task_row


def test_stage3_golden_scenarios() -> None:
    base = datetime(2026, 12, 1, 10, 0, tzinfo=timezone.utc)

    with psycopg.connect(DB_DSN) as conn:
        _reset_and_seed(conn)

        # ------------------------------------------------------------------
        # Scenario 1: Late claim (day-12 visit arrives on day 30)
        # ------------------------------------------------------------------
        s1_events = [
            generate_enrollment_event("PAT-S1", True, base - timedelta(days=30)),
            *generate_adt_discharge_pair("PAT-S1", "ENC-S1", base - timedelta(days=2), base, high_risk_dx="I50.9"),
            CanonicalEvent(
                event_id=CanonicalEvent.generate_event_id("outreach", "OUT-S1", "OUTREACH_OUTCOME", 1),
                source_record_id="OUT-S1",
                source_system=SourceSystem.OUTREACH,
                source_patient_id="PAT-S1",
                encounter_id="ENC-S1",
                event_type=EventType.OUTREACH_OUTCOME,
                event_time=base + timedelta(days=1),
                payload={
                    "outcome": "REACHED_VISIT_BOOKED",
                    "scheduled_visit_date": (base + timedelta(days=5)).date().isoformat(),
                },
            ),
            generate_lagging_claim("PAT-S1", "ENC-S1", service_date=base + timedelta(days=12), lag_days=18),
        ]
        for ev in s1_events:
            process_event_transaction(conn, ev)

        c1, t1 = _fetch_case_and_task(conn, "MEM-S1", "ENC-S1")
        assert c1 == ("RESOLVED", "CONFIRMED_COMPLETE_LATE", "FOLLOWUP_8_14D", 0), f"Scenario 1 failed: {c1}"
        assert t1 is not None and t1[0] == 1 and t1[1] == "RESOLVED", f"Scenario 1 task failed: {t1}"
        print("PASS Scenario 1: Late claim -> RESOLVED / CONFIRMED_COMPLETE_LATE (7d missed, 1 task).")

        # ------------------------------------------------------------------
        # Scenario 2: Late cancellation (visit day 5, cancelled on day 8)
        # ------------------------------------------------------------------
        s2_events = [
            generate_enrollment_event("PAT-S2", True, base - timedelta(days=30)),
            *generate_adt_discharge_pair("PAT-S2", "ENC-S2", base - timedelta(days=2), base, high_risk_dx="J44.9"),
            CanonicalEvent(
                event_id=CanonicalEvent.generate_event_id("outreach", "OUT-S2", "OUTREACH_OUTCOME", 1),
                source_record_id="OUT-S2",
                source_system=SourceSystem.OUTREACH,
                source_patient_id="PAT-S2",
                encounter_id="ENC-S2",
                event_type=EventType.OUTREACH_OUTCOME,
                event_time=base + timedelta(days=1),
                payload={
                    "outcome": "REACHED_VISIT_BOOKED",
                    "scheduled_visit_date": (base + timedelta(days=5)).date().isoformat(),
                },
            ),
            CanonicalEvent(
                event_id=CanonicalEvent.generate_event_id("provider_feed", "PROV-S2", "PROVIDER_APPT_CANCELLED", 1),
                source_record_id="PROV-S2",
                source_system=SourceSystem.PROVIDER_FEED,
                source_patient_id="PAT-S2",
                encounter_id="ENC-S2",
                event_type=EventType.PROVIDER_APPT_CANCELLED,
                event_time=base + timedelta(days=8),
                payload={"reason": "no_show"},
            ),
        ]
        for ev in s2_events:
            process_event_transaction(conn, ev)

        c2, t2 = _fetch_case_and_task(conn, "MEM-S2", "ENC-S2")
        assert c2 == ("ACTION_REQUIRED", "REPORTED_CANCELLED", None, 1), f"Scenario 2 failed: {c2}"
        assert t2 is not None and t2[0] == 1 and t2[1] == "ACTION_REQUIRED", f"Scenario 2 task failed: {t2}"
        print("PASS Scenario 2: Late cancellation -> ACTION_REQUIRED on same alert (escalation_version=1).")

        # ------------------------------------------------------------------
        # Scenario 3: Claim reversal reopens case from RESOLVED
        # ------------------------------------------------------------------
        claim_ev = generate_lagging_claim("PAT-S3", "ENC-S3", service_date=base + timedelta(days=4), lag_days=10)
        reversal_ev = CanonicalEvent(
            event_id=CanonicalEvent.generate_event_id("claims", "CLM-ENC-S3-rev", "CLAIM_REVERSED", 1),
            source_record_id=f"{claim_ev.source_record_id}-REV",
            source_system=SourceSystem.CLAIMS,
            source_patient_id="PAT-S3",
            encounter_id="ENC-S3",
            event_type=EventType.CLAIM_REVERSED,
            event_time=base + timedelta(days=20),
            source_version=1,
            causation_id=claim_ev.event_id,
            payload={"reversal_reference": claim_ev.source_record_id},
        )
        s3_events = [
            generate_enrollment_event("PAT-S3", True, base - timedelta(days=30)),
            *generate_adt_discharge_pair("PAT-S3", "ENC-S3", base - timedelta(days=2), base, high_risk_dx="I21.9"),
            claim_ev,
            reversal_ev,
        ]
        for ev in s3_events:
            process_event_transaction(conn, ev)

        c3, _ = _fetch_case_and_task(conn, "MEM-S3", "ENC-S3")
        assert c3 == ("ACTION_REQUIRED", "NO_EVIDENCE", None, 1), f"Scenario 3 failed: {c3}"
        print("PASS Scenario 3: Claim reversal -> reopened from RESOLVED to ACTION_REQUIRED.")

        # ------------------------------------------------------------------
        # Scenario 4: Non-member dropped & ambiguous match quarantined
        # ------------------------------------------------------------------
        s4_events = [
            generate_enrollment_event("PAT-NONMEM", False, base - timedelta(days=30)),
            *generate_adt_discharge_pair("PAT-NONMEM", "ENC-NONMEM", base - timedelta(days=2), base),
            *generate_adt_discharge_pair("PAT-AMBIG", "ENC-AMBIG", base - timedelta(days=2), base),
        ]
        for ev in s4_events:
            process_event_transaction(conn, ev)

        c4_non, t4_non = _fetch_case_and_task(conn, "MEM-NONMEM", "ENC-NONMEM")
        assert (
            c4_non is not None
            and c4_non[0] == "DROPPED"
            and t4_non is not None
            and t4_non[0] == 0
        ), f"Scenario 4 non-member failed: {c4_non}, {t4_non}"

        with conn.cursor() as cur:
            cur.execute("SELECT reason FROM identity_quarantine WHERE source_patient_id = 'PAT-AMBIG'")
            q_rows = cur.fetchall()
            assert q_rows and all(r[0] == "AMBIGUOUS" for r in q_rows), f"Scenario 4 quarantine failed: {q_rows}"
        print("PASS Scenario 4: Non-member DROPPED, ambiguous match QUARANTINED with 0 tasks.")

        # ------------------------------------------------------------------
        # Scenario 5: Discharge cancelled -> INVALIDATED
        # ------------------------------------------------------------------
        _, disch_s5 = generate_adt_discharge_pair("PAT-S5", "ENC-S5", base - timedelta(days=2), base)
        cancel_s5 = CanonicalEvent(
            event_id=CanonicalEvent.generate_event_id("HIE", "ENC-S5-A13", "DISCHARGE_CANCELLED", 2),
            source_record_id="ENC-S5",
            source_system=SourceSystem.HIE,
            source_patient_id="PAT-S5",
            encounter_id="ENC-S5",
            event_type=EventType.DISCHARGE_CANCELLED,
            event_time=base + timedelta(hours=3),
            source_version=2,
            causation_id=disch_s5.event_id,
            payload={"hl7_type": "A13"},
        )
        s5_events = [
            generate_enrollment_event("PAT-S5", True, base - timedelta(days=30)),
            disch_s5,
            cancel_s5,
        ]
        for ev in s5_events:
            process_event_transaction(conn, ev)

        c5, t5 = _fetch_case_and_task(conn, "MEM-S5", "ENC-S5")
        assert c5[0] == "INVALIDATED" and t5[1] == "INVALIDATED", f"Scenario 5 failed: {c5}, {t5}"
        print("PASS Scenario 5: Discharge cancelled -> INVALIDATED.")


if __name__ == "__main__":
    test_stage3_golden_scenarios()