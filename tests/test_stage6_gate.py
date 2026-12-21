import shutil
import subprocess
from datetime import datetime, timedelta, timezone
from pathlib import Path

import psycopg

from analytics.load_duckdb import sync_sources_to_duckdb
from analytics.reconcile_bronze import reconcile_and_recover
from core.case_rebuild import process_event_transaction
from generators.synthetic_generators import (
    generate_adt_discharge_pair,
    generate_enrollment_event,
    generate_lagging_claim,
)

DB_DSN = "postgresql://care_admin:care_dev_password@localhost:5432/care_transition"


def test_stage6_analytics_gate() -> None:
    bronze_dir = Path("data/bronze/test_stage6")
    if bronze_dir.exists():
        shutil.rmtree(bronze_dir)

    base = datetime(2026, 10, 1, 10, 0, tzinfo=timezone.utc)

    with psycopg.connect(DB_DSN) as conn:
        with conn.transaction():
            with conn.cursor() as cur:
                cur.execute(
                    """
                    TRUNCATE TABLE
                        dashboard_audit_log, outbox, alert_history, outreach_task,
                        case_history, followup_case, identity_quarantine,
                        enrollment, member_crosswalk, event_log, inbox
                    RESTART IDENTITY CASCADE
                    """
                )
                cur.execute(
                    """
                    INSERT INTO member_crosswalk (
                        source_system, source_patient_id, member_key, link_reason, confidence
                    )
                    VALUES
                        ('HIE', 'PAT-A1', 'MEM-A1', 'exact_mrn', 1.000),
                        ('enrollment', 'PAT-A1', 'MEM-A1', 'exact_ssn_dob', 1.000),
                        ('claims', 'PAT-A1', 'MEM-A1', 'exact_ssn_dob', 1.000),
                        ('HIE', 'PAT-A2', 'MEM-A2', 'exact_mrn', 1.000),
                        ('enrollment', 'PAT-A2', 'MEM-A2', 'exact_ssn_dob', 1.000)
                    """
                )

        events = [
            generate_enrollment_event("PAT-A1", True, base - timedelta(days=30)),
            *generate_adt_discharge_pair("PAT-A1", "ENC-A1", base - timedelta(days=2), base, high_risk_dx="I50.9"),
            generate_lagging_claim("PAT-A1", "ENC-A1", service_date=base + timedelta(days=4), lag_days=15),
            generate_enrollment_event("PAT-A2", True, base - timedelta(days=30)),
            *generate_adt_discharge_pair("PAT-A2", "ENC-A2", base - timedelta(days=2), base, high_risk_dx="J44.9"),
        ]
        for ev in events:
            process_event_transaction(conn, ev)

    # 1. Reconcile & recover Bronze from event_log
    is_consistent, recovered = reconcile_and_recover(bronze_dir=str(bronze_dir))
    assert is_consistent and recovered == len(events), f"Reconciliation failed: {is_consistent}, {recovered}"
    print(f"PASS Bronze Reconciliation: {recovered} events recovered and hourly checksums matched.")

    # 2. Load Bronze + operational snapshots into DuckDB
    sync_sources_to_duckdb(
        duckdb_path="data/analytics.duckdb",
        bronze_glob=f"{bronze_dir}/**/*.parquet",
    )

    # 3. Run dbt models & dbt tests (including stream-and-batch consistency)
    subprocess.run(
        ["dbt", "run", "--project-dir", "analytics", "--profiles-dir", "analytics"],
        check=True,
    )
    subprocess.run(
        ["dbt", "test", "--project-dir", "analytics", "--profiles-dir", "analytics"],
        check=True,
    )
    print("PASS Stage 6 Gate: dbt run and all dbt tests (including stream-and-batch consistency) passed.")


if __name__ == "__main__":
    test_stage6_analytics_gate()