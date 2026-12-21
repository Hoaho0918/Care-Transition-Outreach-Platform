import json
import os
import time
from datetime import datetime, timezone
from typing import Dict, List

import pyarrow as pa
import pyarrow.parquet as pq
from confluent_kafka import Consumer

from ingest.dlq import DLQHandler
from ingest.validator import validate_raw_message


class BronzeSink:
    def __init__(
        self,
        bootstrap_servers: str = "localhost:9092",
        group_id: str = "bronze-sink-group-b",
        topics: List[str] | None = None,
        output_dir: str = "data/bronze/events",
        batch_interval_seconds: int = 30,
    ):
        self.topics = topics or ["hie.adt.v1", "claims.v1", "enrollment.v1", "outreach.v1"]
        self.output_dir = output_dir
        self.batch_interval_seconds = batch_interval_seconds

        self.consumer = Consumer({
            "bootstrap.servers": bootstrap_servers,
            "group.id": group_id,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,  # Commit only after Bronze batch succeeds
        })
        self.dlq = DLQHandler(bootstrap_servers=bootstrap_servers)
        self.seen_event_ids: set[str] = self._load_existing_event_ids()

    def _load_existing_event_ids(self) -> set[str]:
        """Loads previously written event_ids to maintain idempotency across restarts."""
        if not os.path.exists(self.output_dir):
            return set()
        try:
            dataset = pq.ParquetDataset(self.output_dir)
            table = dataset.read(columns=["event_id"])
            return set(table["event_id"].to_pylist())
        except Exception:
            return set()

    def flush_batch(self, buffer: List[Dict]) -> int:
        """De-duplicates buffered events by event_id and writes date-partitioned Parquet."""
        if not buffer:
            return 0

        deduped: List[Dict] = []
        for record in buffer:
            eid = record["event_id"]
            if eid not in self.seen_event_ids:
                self.seen_event_ids.add(eid)
                deduped.append(record)

        if not deduped:
            return 0

        os.makedirs(self.output_dir, exist_ok=True)
        table = pa.Table.from_pylist(deduped)
        pq.write_to_dataset(
            table,
            root_path=self.output_dir,
            partition_cols=["event_date"],
        )
        return len(deduped)

    def run(self, max_idle_cycles: int | None = None) -> None:
        """
        Polls Redpanda topics, validates messages, routes failures to DLQ,
        and flushes de-duplicated Bronze batches every 30 seconds.
        """
        self.consumer.subscribe(self.topics)
        buffer: List[Dict] = []
        last_flush = time.monotonic()
        idle_cycles = 0

        try:
            while True:
                msg = self.consumer.poll(timeout=1.0)
                now = time.monotonic()

                if msg is not None and not msg.error():
                    idle_cycles = 0
                    result = validate_raw_message(msg.value())
                    if not result.is_valid or result.event is None:
                        self.dlq.send_to_dlq(
                            raw_bytes=msg.value(),
                            source_topic=msg.topic(),
                            reason_code=result.reason_code or "VALIDATION_ERROR",
                            error_detail=result.error_detail,
                        )
                    else:
                        ev = result.event
                        buffer.append({
                            "event_id": ev.event_id,
                            "source_record_id": ev.source_record_id,
                            "source_system": ev.source_system.value,
                            "source_patient_id": ev.source_patient_id,
                            "encounter_id": ev.encounter_id,
                            "event_type": ev.event_type.value,
                            "event_time": ev.event_time.isoformat(),
                            "ingested_at": ev.ingested_at.isoformat(),
                            "source_version": ev.source_version,
                            "source_sequence": ev.source_sequence,
                            "causation_id": ev.causation_id,
                            "correlation_id": ev.correlation_id,
                            "payload_json": json.dumps(ev.payload, sort_keys=True),
                            "event_date": ev.event_time.date().isoformat(),
                        })
                else:
                    idle_cycles += 1

                # Flush every 30 seconds (or when shutting down on idle test mode)
                should_flush = (now - last_flush) >= self.batch_interval_seconds
                should_stop = max_idle_cycles is not None and idle_cycles >= max_idle_cycles

                if (should_flush or should_stop) and buffer:
                    written = self.flush_batch(buffer)
                    self.consumer.commit(asynchronous=False)
                    print(f"[{datetime.now(timezone.utc).isoformat()}] Flushed {written} events to Bronze.")
                    buffer.clear()
                    last_flush = now

                if should_stop:
                    break
        finally:
            self.consumer.close()