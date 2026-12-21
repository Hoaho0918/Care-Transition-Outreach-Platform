import hashlib
import json
import shutil
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pyarrow.parquet as pq
from confluent_kafka import Consumer, Producer

from generators.replayer import EventReplayer
from generators.synthetic_generators import (
    generate_adt_discharge_pair,
    generate_enrollment_event,
    generate_lagging_claim,
)
from sinks.bronze_sink import BronzeSink


def _snapshot_bronze(bronze_dir: str) -> dict[str, str]:
    """Reads all Parquet rows and returns a sorted {event_id: payload_sha256} map."""
    dataset = pq.ParquetDataset(bronze_dir)
    table = dataset.read()
    rows = table.to_pylist()
    snapshot = {}
    for row in rows:
        eid = row["event_id"]
        # Hash the canonical fields to verify exact content equivalence
        canonical_str = json.dumps(
            {
                "event_id": eid,
                "source_record_id": row["source_record_id"],
                "source_system": row["source_system"],
                "source_patient_id": row["source_patient_id"],
                "encounter_id": row["encounter_id"],
                "event_type": row["event_type"],
                "event_time": row["event_time"],
                "payload_json": row["payload_json"],
            },
            sort_keys=True,
        )
        snapshot[eid] = hashlib.sha256(canonical_str.encode("utf-8")).hexdigest()
    return dict(sorted(snapshot.items()))


def test_stage1_replay_and_dlq():
    run1_dir = Path("data/bronze/test_run1")
    run2_dir = Path("data/bronze/test_run2")
    for d in (run1_dir, run2_dir):
        if d.exists():
            shutil.rmtree(d)

    # 1. Build a deterministic synthetic event batch
    base_time = datetime(2026, 12, 1, 10, 0, tzinfo=timezone.utc)
    events = [
        generate_enrollment_event("PAT-TEST-1", is_enrolled=True, effective_date=base_time - timedelta(days=30)),
        *generate_adt_discharge_pair("PAT-TEST-1", "ENC-TEST-1", base_time - timedelta(days=2), base_time),
        generate_lagging_claim("PAT-TEST-1", "ENC-TEST-1-FU", base_time + timedelta(days=4), lag_days=15),
    ]

    # 2. Publish events (with an intentional duplicate) + 1 malformed event
    replayer = EventReplayer()
    sent = replayer.publish_events(events, inject_duplicates=True)
    print(f"Published {sent} valid events (including 1 duplicate).")

    producer = Producer({"bootstrap.servers": "localhost:9092"})
    bad_payload = json.dumps({"source_system": "HIE", "event_type": "DISCHARGE"}).encode("utf-8")
    producer.produce(topic="hie.adt.v1", key=b"HIE:BAD-PAT", value=bad_payload)
    producer.flush()
    print("Published 1 malformed event to test DLQ routing.")

    # Unique group IDs per test run ensure both sinks read from earliest offset
    run_suffix = int(time.time())

    # 3. Run 1: Consume from earliest and write to Bronze Run 1
    sink1 = BronzeSink(
        group_id=f"bronze-gate-run1-{run_suffix}",
        output_dir=str(run1_dir),
        batch_interval_seconds=2,
    )
    sink1.run(max_idle_cycles=3)

    # 4. Run 2: Replay the exact same stream into Bronze Run 2
    sink2 = BronzeSink(
        group_id=f"bronze-gate-run2-{run_suffix}",
        output_dir=str(run2_dir),
        batch_interval_seconds=2,
    )
    sink2.run(max_idle_cycles=3)

    # 5. Assert identical Bronze output
    snap1 = _snapshot_bronze(str(run1_dir))
    snap2 = _snapshot_bronze(str(run2_dir))

    assert len(snap1) >= len(events), f"Expected at least {len(events)} unique events, got {len(snap1)}"
    assert snap1 == snap2, "Mismatch between Bronze Run 1 and Bronze Run 2!"
    print(f"PASS: Replay reproduced identical Bronze store ({len(snap1)} unique events).")

    # 6. Assert malformed event landed in dlq.v1
    dlq_consumer = Consumer({
        "bootstrap.servers": "localhost:9092",
        "group.id": f"dlq-check-{run_suffix}",
        "auto.offset.reset": "earliest",
    })
    dlq_consumer.subscribe(["dlq.v1"])
    dlq_found = False
    for _ in range(5):
        msg = dlq_consumer.poll(timeout=1.0)
        if msg and not msg.error():
            rec = json.loads(msg.value().decode("utf-8"))
            if rec.get("reason_code") == "MISSING_REQUIRED_FIELD":
                dlq_found = True
                break
    dlq_consumer.close()

    assert dlq_found, "Malformed event was not routed to dlq.v1!"
    print("PASS: Malformed event routed to dlq.v1 with MISSING_REQUIRED_FIELD.")


if __name__ == "__main__":
    test_stage1_replay_and_dlq()