from datetime import datetime, timedelta, timezone
import psycopg

from core.case_rebuild import process_event_transaction
from core.operations import (
    acknowledge_task,
    assign_task_owner,
    get_care_manager_worklist,
)
from generators.synthetic_generators import (
    generate_adt_discharge_pair,
    generate_enrollment_event,
)
from schemas.canonical_event import CanonicalEvent, EventType, SourceSystem
from workers.sweep_worker import SweepWorker

DB_DSN = "postgresql://care_admin:care_dev_password@localhost:5432/care_transition"


def _reset_and_seed(conn: psycopg.Connection) -> None:
    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute(
                """
                TRUNCATE TABLE
                    dashboard_audit_log,
                    outbox,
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
                    ('HIE', 'PAT-OP1', 'MEM-OP1', 'exact_mrn', 1.000),
                    ('enrollment', 'PAT-OP1', 'MEM-OP1', 'exact_ssn_dob', 1.000),
                    ('HIE', 'PAT-OP2', 'MEM-OP2', 'exact_mrn', 1.000),
                    ('enrollment', 'PAT-OP2', 'MEM-OP2', 'exact_ssn_dob', 1.000),
                    ('outreach', 'PAT-OP2', 'MEM-OP2', 'exact_mrn', 1.000)
                """
            )


def test_stage5_operations() -> None:
    base = datetime(2026, 12, 1, 10, 0, tzinfo=timezone.utc)

    with psycopg.connect(DB_DSN) as conn:
        _reset_and_seed(conn)

        # Seed two high-risk discharges
        for pat, enc in [("PAT-OP1", "ENC-OP1"), ("PAT-OP2", "ENC-OP2")]:
            process_event_transaction(conn, generate_enrollment_event(pat, True, base - timedelta(days=30)))
            for ev in generate_adt_discharge_pair(pat, enc, base - timedelta(days=2), base, high_risk_dx="I50.9"):
                process_event_transaction(conn, ev)

        # Record visit booked for PAT-OP2 on day 5
        process_event_transaction(
            conn,
            CanonicalEvent(
                event_id=CanonicalEvent.generate_event_id("outreach", "OUT-OP2", "OUTREACH_OUTCOME", 1),
                source_record_id="OUT-OP2",
                source_system=SourceSystem.OUTREACH,
                source_patient_id="PAT-OP2",
                encounter_id="ENC-OP2",
                event_type=EventType.OUTREACH_OUTCOME,
                event_time=base + timedelta(days=1),
                payload={
                    "outcome": "REACHED_VISIT_BOOKED",
                    "scheduled_visit_date": (base + timedelta(days=5)).date().isoformat(),
                },
            ),
        )

        # ------------------------------------------------------------------
        # 1. Ownership, Daily Cap, Acknowledgment & Worklist Audit
        # ------------------------------------------------------------------
        with conn.cursor() as cur:
            cur.execute("SELECT task_id FROM outreach_task WHERE member_key = 'MEM-OP1'")
            (task_op1,) = cur.fetchone()
            cur.execute("SELECT task_id FROM outreach_task WHERE member_key = 'MEM-OP2'")
            (task_op2,) = cur.fetchone()

        assert assign_task_owner(conn, task_op1, "CM-ALICE", daily_cap=1) is True
        # Second claim on same task fails (one owner per case)
        assert assign_task_owner(conn, task_op1, "CM-BOB", daily_cap=5) is False
        # Daily cap=1 blocks CM-ALICE from claiming a second task
        assert assign_task_owner(conn, task_op2, "CM-ALICE", daily_cap=1) is False

        assert acknowledge_task(conn, task_op1, "CM-ALICE") is True
        worklist = get_care_manager_worklist(conn, viewer_id="CM-ALICE", owner="CM-ALICE")
        assert len(worklist) == 1

        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM dashboard_audit_log WHERE viewer_id = 'CM-ALICE'")
            (audit_count,) = cur.fetchone()
            assert audit_count == 3  # CLAIM_TASK + ACK_TASK + VIEW_WORKLIST
        print("PASS Ops 1: Single owner, daily cap, acknowledgment, and worklist audit verified.")

        # ------------------------------------------------------------------
        # 2. Sweep at +50h -> OP1 moves to OUTREACH_OVERDUE (idempotent on repeat)
        # ------------------------------------------------------------------
        sweep = SweepWorker(db_dsn=DB_DSN)
        res_50h = sweep.run_sweep(conn, as_of=base + timedelta(hours=50))
        assert res_50h["outreach_overdue"] == 1

        # Repeated sweep at +51h must NOT re-escalate or create a second outbox row
        res_51h = sweep.run_sweep(conn, as_of=base + timedelta(hours=51))
        assert res_51h["outreach_overdue"] == 0

        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM outbox WHERE case_id = (SELECT case_id FROM followup_case WHERE member_key = 'MEM-OP1')")
            (outbox_count,) = cur.fetchone()
            assert outbox_count == 2  # 1 OUTREACH_CREATED + 1 ESCALATION
        print("PASS Ops 2: OUTREACH_OVERDUE sweep escalated once and stayed idempotent on repeat.")

        # ------------------------------------------------------------------
        # 3. Sweep at +7d -> OP2 moves to AWAITING_CLAIM; +31d -> CLOSED_UNCONFIRMED
        # ------------------------------------------------------------------
        res_7d = sweep.run_sweep(conn, as_of=base + timedelta(days=7))
        assert res_7d["awaiting_claim"] == 1

        res_31d = sweep.run_sweep(conn, as_of=base + timedelta(days=31))
        assert res_31d["closed_unconfirmed"] == 1

        with conn.cursor() as cur:
            cur.execute("SELECT case_status, outcome_class FROM followup_case WHERE member_key = 'MEM-OP2'")
            status_op2, outcome_op2 = cur.fetchone()
            assert status_op2 == "CLOSED_UNCONFIRMED" and outcome_op2 is None
        print("PASS Ops 3: AWAITING_VISIT -> AWAITING_CLAIM -> CLOSED_UNCONFIRMED (outcome_class preserved).")


if __name__ == "__main__":
    test_stage5_operations()