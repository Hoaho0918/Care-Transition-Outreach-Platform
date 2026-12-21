import hashlib
import json
from datetime import timezone
from pathlib import Path
from typing import Dict, Tuple

import duckdb
import psycopg

from sinks.bronze_sink import BronzeSink

DB_DSN = "postgresql://care_admin:care_dev_password@localhost:5432/care_transition"


def _hourly_checksums_pg(conn: psycopg.Connection) -> Dict[str, Tuple[int, str]]:
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT date_trunc('hour', event_time) AS hr, event_id
            FROM event_log
            ORDER BY hr, event_id
            """
        )
        rows = cur.fetchall()

    buckets: Dict[str, list[str]] = {}
    for hr, event_id in rows:
        key = hr.astimezone(timezone.utc).isoformat()
        buckets.setdefault(key, []).append(event_id)

    return {
        hr: (len(ids), hashlib.sha256(",".join(ids).encode("utf-8")).hexdigest())
        for hr, ids in buckets.items()
    }


def _hourly_checksums_bronze(bronze_glob: str) -> Dict[str, Tuple[int, str]]:
    con = duckdb.connect()
    rows = con.execute(
        f"""
        SELECT DISTINCT
            date_trunc('hour', CAST(event_time AS TIMESTAMPTZ)) AS hr,
            event_id
        FROM read_parquet('{bronze_glob}', hive_partitioning=true)
        ORDER BY hr, event_id
        """
    ).fetchall()
    con.close()

    buckets: Dict[str, list[str]] = {}
    for hr, event_id in rows:
        key = hr.astimezone(timezone.utc).isoformat()
        buckets.setdefault(key, []).append(event_id)

    return {
        hr: (len(ids), hashlib.sha256(",".join(ids).encode("utf-8")).hexdigest())
        for hr, ids in buckets.items()
    }


def reconcile_and_recover(
    bronze_dir: str = "data/bronze/test_stage6",
) -> Tuple[bool, int]:
    """
    Compares hourly event counts and ID checksums between PostgreSQL event_log and Bronze.
    Exports any missing events from event_log to Bronze and re-verifies.
    Returns (is_consistent, recovered_count).
    """
    bronze_glob = f"{bronze_dir}/**/*.parquet"
    recovered = 0

    with psycopg.connect(DB_DSN) as conn:
        pg_stats = _hourly_checksums_pg(conn)
        bronze_exists = any(Path(bronze_dir).rglob("*.parquet"))
        bronze_stats = _hourly_checksums_bronze(bronze_glob) if bronze_exists else {}

        if pg_stats != bronze_stats:
            # Recover missing event_ids from durable operational event_log
            con = duckdb.connect()
            existing_ids = set()
            if bronze_exists:
                existing_ids = {
                    r[0]
                    for r in con.execute(
                        f"SELECT DISTINCT event_id FROM read_parquet('{bronze_glob}', hive_partitioning=true)"
                    ).fetchall()
                }
            con.close()

            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT event_id, source_record_id, source_system, source_patient_id,
                           encounter_id, event_type, event_time, ingested_at,
                           source_version, source_sequence, causation_id, correlation_id, payload
                    FROM event_log
                    """
                )
                all_pg_rows = cur.fetchall()

            missing_batch = []
            for r in all_pg_rows:
                if r[0] not in existing_ids:
                    payload_str = r[12] if isinstance(r[12], str) else json.dumps(r[12], sort_keys=True)
                    missing_batch.append(
                        {
                            "event_id": r[0],
                            "source_record_id": r[1],
                            "source_system": r[2],
                            "source_patient_id": r[3],
                            "encounter_id": r[4],
                            "event_type": r[5],
                            "event_time": r[6].isoformat(),
                            "ingested_at": r[7].isoformat(),
                            "source_version": r[8],
                            "source_sequence": r[9],
                            "causation_id": r[10],
                            "correlation_id": r[11],
                            "payload_json": payload_str,
                            "event_date": r[6].date().isoformat(),
                        }
                    )

            if missing_batch:
                sink = BronzeSink(output_dir=bronze_dir, batch_interval_seconds=1)
                recovered = sink.flush_batch(missing_batch)

            bronze_stats = _hourly_checksums_bronze(bronze_glob)

        return (pg_stats == bronze_stats), recovered
