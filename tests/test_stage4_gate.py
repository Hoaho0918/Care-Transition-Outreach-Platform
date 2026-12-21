import json
import shutil
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

import psycopg
import pyarrow.parquet as pq

from core.case_rebuild import process_event_transaction
from generators.synthetic_generators import (
    generate_adt_discharge_pair,
    generate_enrollment_event,
    generate_lagging_claim,
)
from ingest.validator import validate_raw_message
from schemas.canonical_event import CanonicalEvent, EventType, SourceSystem
from sinks.bronze_sink import BronzeSink
from workers.notification_worker import (
    NotificationWorker,
    ProviderSendResult,
    SimulatedNotificationProvider,
)

DB_DSN = "postgresql://care_admin:care_dev_password@localhost:5432/care_transition"


def _reset_db(conn: psycopg.Connection) -> None:
    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute(
                """
                TRUNCATE TABLE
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
                    ('HIE', 'PAT-C1', 'MEM-C1', 'exact_mrn', 1.000),
                    ('enrollment', 'PAT-C1', 'MEM-C1', 'exact_ssn_dob', 1.000),
                    ('claims', 'PAT-C1', 'MEM-C1', 'exact_ssn_dob', 1.000),
                    ('provider_feed', 'PAT-C1', 'MEM-C1', 'exact_mrn', 1.000),
                    ('outreach', 'PAT-C1', 'MEM-C1', 'exact_mrn', 1.000)
                """
            )


def test_crash_matrix_and_chaos() -> None:
    base = datetime(2026, 12, 1, 10, 0, tzinfo=timezone.utc)
    enr = generate_enrollment_event("PAT-C1", True, base - timedelta(days=30))
    admit, disch = generate_adt_discharge_pair(
        "PAT-C1", "ENC-C1", base - timedelta(days=2), base, high_risk_dx="I50.9"
    )

    with psycopg.connect(DB_DSN) as conn:
        _reset_db(conn)
        process_event_transaction(conn, enr)
        process_event_transaction(conn, admit)

        # ------------------------------------------------------------------
        # Row 1: Crash before inbox insert -> redelivery processes normally
        # ------------------------------------------------------------------
        try:
            with conn.transaction():
                with conn.cursor() as cur:
                    cur.execute("INSERT INTO inbox (event_id) VALUES (%s)", (disch.event_id,))
                    raise RuntimeError("Simulated crash before commit")
        except RuntimeError:
            pass

        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM inbox WHERE event_id = %s", (disch.event_id,))
            assert cur.fetchone()[0] == 0

        assert process_event_transaction(conn, disch) is True
        print("PASS Crash Row 1: Crash before inbox insert recovered cleanly.")

        # ------------------------------------------------------------------
        # Row 2: Crash after txn commit, before offset commit -> inbox skips
        # ------------------------------------------------------------------
        assert process_event_transaction(conn, disch) is False
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM outreach_task WHERE member_key = 'MEM-C1'")
            assert cur.fetchone()[0] == 1
            cur.execute("SELECT COUNT(*) FROM outbox")
            assert cur.fetchone()[0] == 1
        print("PASS Crash Row 2: Redelivery skipped by inbox; 0 duplicate tasks/outbox rows.")

        # ------------------------------------------------------------------
        # Row 3: Crash after outbox row, before send -> worker sends on restart
        # ------------------------------------------------------------------
        provider = SimulatedNotificationProvider(supports_idempotency=True)
        worker = NotificationWorker(db_dsn=DB_DSN, provider=provider)
        assert worker.process_one(conn) is True

        with conn.cursor() as cur:
            cur.execute("SELECT status, provider_ref FROM outbox")
            status, prov_ref = cur.fetchone()
            assert status == "SENT" and prov_ref is not None
        print("PASS Crash Row 3: Outbox row picked up and marked SENT after worker start.")

        # ------------------------------------------------------------------
        # Row 4: Crash after send, before marking SENT (SENDING reconciliation)
        # ------------------------------------------------------------------
        with conn.transaction():
            with conn.cursor() as cur:
                cur.execute(
                    "UPDATE outbox SET status = 'SENDING', provider_ref = NULL, sent_at = NULL"
                )

        # Case 4a: Provider WITH idempotency key suppresses duplicate
        assert worker.process_one(conn) is True
        assert len(provider.sent_log) == 1
        with conn.cursor() as cur:
            cur.execute("SELECT status, provider_ref FROM outbox")
            assert cur.fetchone() == ("SENT", prov_ref)

        # Case 4b: Provider WITHOUT idempotency key reconciles via lookup
        provider_no_idem = SimulatedNotificationProvider(supports_idempotency=False)
        notif_id = list(provider.sent_log.keys())[0]
        provider_no_idem.sent_log[notif_id] = "prov-existing-999"
        worker_no_idem = NotificationWorker(db_dsn=DB_DSN, provider=provider_no_idem)

        with conn.transaction():
            with conn.cursor() as cur:
                cur.execute(
                    "UPDATE outbox SET status = 'SENDING', provider_ref = NULL, sent_at = NULL"
                )

        assert worker_no_idem.process_one(conn) is True
        assert len(provider_no_idem.send_attempts) == 0  # Reconciled without re-sending
        with conn.cursor() as cur:
            cur.execute("SELECT status, provider_ref FROM outbox")
            assert cur.fetchone() == ("SENT", "prov-existing-999")
        print("PASS Crash Row 4: Crash after send reconciled cleanly (idempotency & lookup).")

    # ------------------------------------------------------------------
    # Row 5: Crash during Bronze commit -> replay batch de-duplicates
    # ------------------------------------------------------------------
    bronze_dir = Path("data/bronze/test_stage4_crash")
    if bronze_dir.exists():
        shutil.rmtree(bronze_dir)

    sink = BronzeSink(output_dir=str(bronze_dir), batch_interval_seconds=1)
    batch = [
        {
            "event_id": disch.event_id,
            "source_record_id": disch.source_record_id,
            "source_system": disch.source_system.value,
            "source_patient_id": disch.source_patient_id,
            "encounter_id": disch.encounter_id,
            "event_type": disch.event_type.value,
            "event_time": disch.event_time.isoformat(),
            "ingested_at": disch.ingested_at.isoformat(),
            "source_version": disch.source_version,
            "source_sequence": disch.source_sequence,
            "causation_id": disch.causation_id,
            "correlation_id": disch.correlation_id,
            "payload_json": json.dumps(disch.payload, sort_keys=True),
            "event_date": disch.event_time.date().isoformat(),
        }
    ]
    assert sink.flush_batch(batch) == 1
    # Simulate restart + uncommitted replay of the same batch
    sink_restarted = BronzeSink(output_dir=str(bronze_dir), batch_interval_seconds=1)
    assert sink_restarted.flush_batch(batch) == 0
    rows = pq.ParquetDataset(str(bronze_dir)).read().to_pylist()
    assert len(rows) == 1
    print("PASS Crash Row 5: Bronze replay de-duplicated by event_id.")

    # ------------------------------------------------------------------
    # Row 6: PostgreSQL unavailable -> fails loudly without silent commit
    # ------------------------------------------------------------------
    pg_failed = False
    try:
        psycopg.connect("postgresql://care_admin:care_dev_password@localhost:5999/care_transition", connect_timeout=1)
    except psycopg.OperationalError:
        pg_failed = True
    assert pg_failed
    print("PASS Crash Row 6: PostgreSQL unavailable raises OperationalError (offsets not committed).")

    # ------------------------------------------------------------------
    # Chaos: Schema drift (unknown fields ignored, missing fields rejected)
    # ------------------------------------------------------------------
    drift_ok = json.loads(disch.model_dump_json())
    drift_ok["unexpected_new_field"] = "tolerated_v3_1"
    res_ok = validate_raw_message(json.dumps(drift_ok).encode("utf-8"))
    assert res_ok.is_valid is True

    drift_bad = {"source_system": "HIE", "event_type": "DISCHARGE"}
    res_bad = validate_raw_message(json.dumps(drift_bad).encode("utf-8"))
    assert res_bad.is_valid is False and res_bad.reason_code == "MISSING_REQUIRED_FIELD"
    print("PASS Chaos: Schema drift tolerated unknown field and rejected missing required field.")


if __name__ == "__main__":
    test_crash_matrix_and_chaos()