import duckdb
import psycopg

DB_DSN = "postgresql://care_admin:care_dev_password@localhost:5432/care_transition"


def sync_sources_to_duckdb(
    duckdb_path: str = "data/analytics.duckdb",
    bronze_glob: str = "data/bronze/**/*.parquet",
) -> None:
    """
    Loads Bronze Parquet events and operational reference tables into DuckDB
    so dbt models can run claim-chain reconciliation, cohort measures, and
    stream-vs-batch consistency checks.
    """
    con = duckdb.connect(duckdb_path)

    # 1. Load Bronze Parquet (deduplicated by event_id)
    con.execute(f"""
        CREATE OR REPLACE TABLE raw_bronze_events AS
        SELECT DISTINCT ON (event_id)
            event_id,
            source_record_id,
            source_system,
            source_patient_id,
            encounter_id,
            event_type,
            CAST(event_time AS TIMESTAMPTZ) AS event_time,
            CAST(ingested_at AS TIMESTAMPTZ) AS ingested_at,
            source_version,
            source_sequence,
            causation_id,
            correlation_id,
            payload_json
        FROM read_parquet('{bronze_glob}', hive_partitioning=true)
        ORDER BY event_id, ingested_at DESC
    """)

    # 2. Load operational reference & stream-path state from PostgreSQL
    with psycopg.connect(DB_DSN) as pg:
        with pg.cursor() as cur:
            cur.execute("""
                SELECT source_system, source_patient_id, member_key, valid_from, valid_to
                FROM member_crosswalk
            """)
            cw_rows = cur.fetchall()

            cur.execute("""
                SELECT case_id, member_key, encounter_id, case_status, evidence_status,
                       eligibility_status, outcome_class, discharge_time, confirmed_service_date
                FROM followup_case
            """)
            case_rows = cur.fetchall()

    con.execute("""
        CREATE OR REPLACE TABLE raw_member_crosswalk (
            source_system VARCHAR,
            source_patient_id VARCHAR,
            member_key VARCHAR,
            valid_from TIMESTAMPTZ,
            valid_to TIMESTAMPTZ
        )
    """)
    if cw_rows:
        con.executemany("INSERT INTO raw_member_crosswalk VALUES (?, ?, ?, ?, ?)", cw_rows)

    con.execute("""
        CREATE OR REPLACE TABLE raw_stream_followup_case (
            case_id VARCHAR,
            member_key VARCHAR,
            encounter_id VARCHAR,
            case_status VARCHAR,
            evidence_status VARCHAR,
            eligibility_status VARCHAR,
            outcome_class VARCHAR,
            discharge_time TIMESTAMPTZ,
            confirmed_service_date DATE
        )
    """)
    if case_rows:
        con.executemany("INSERT INTO raw_stream_followup_case VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)", case_rows)

    con.close()


if __name__ == "__main__":
    sync_sources_to_duckdb()