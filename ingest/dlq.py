import json
from datetime import datetime, timezone
from typing import Any, Dict, Optional
from confluent_kafka import Consumer, Producer
from pydantic import BaseModel, Field


class DLQRecord(BaseModel):
    reason_code: str
    error_detail: Optional[str] = None
    original_payload: str                     # Raw string or base64/JSON of original message
    source_system: str = "unknown"
    source_topic: str
    timestamp: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    owner: Optional[str] = None               # Assigned engineer/operator
    resolution_state: str = "OPEN"            # OPEN, IN_REVIEW, RESOLVED, IGNORED


class DLQHandler:
    def __init__(self, bootstrap_servers: str = "localhost:9092", dlq_topic: str = "dlq.v1"):
        self.dlq_topic = dlq_topic
        self.bootstrap_servers = bootstrap_servers
        self.producer = Producer({"bootstrap.servers": bootstrap_servers})

    def send_to_dlq(
        self,
        raw_bytes: bytes,
        source_topic: str,
        reason_code: str,
        error_detail: Optional[str] = None,
        source_system: str = "unknown",
    ) -> DLQRecord:
        """Publishes a failed event to dlq.v1 with metadata for audit and replay."""
        try:
            payload_str = raw_bytes.decode("utf-8")
        except UnicodeDecodeError:
            payload_str = raw_bytes.hex()

        record = DLQRecord(
            reason_code=reason_code,
            error_detail=error_detail,
            original_payload=payload_str,
            source_system=source_system,
            source_topic=source_topic,
        )

        self.producer.produce(
            topic=self.dlq_topic,
            key=f"{source_system}:{source_topic}".encode("utf-8"),
            value=record.model_dump_json().encode("utf-8"),
        )
        self.producer.flush()
        return record


def replay_dlq_messages(
    bootstrap_servers: str = "localhost:9092",
    dlq_topic: str = "dlq.v1",
    max_messages: int = 100,
) -> int:
    """
    CLI utility to read OPEN records from dlq.v1 and replay them to their original source_topic.
    """
    consumer = Consumer({
        "bootstrap.servers": bootstrap_servers,
        "group.id": "dlq-replay-cli",
        "auto.offset.reset": "earliest",
    })
    producer = Producer({"bootstrap.servers": bootstrap_servers})
    consumer.subscribe([dlq_topic])

    replayed = 0
    try:
        while replayed < max_messages:
            msg = consumer.poll(timeout=1.0)
            if msg is None:
                break
            if msg.error():
                continue

            dlq_rec = DLQRecord.model_validate_json(msg.value().decode("utf-8"))
            if dlq_rec.resolution_state == "OPEN":
                producer.produce(
                    topic=dlq_rec.source_topic,
                    value=dlq_rec.original_payload.encode("utf-8"),
                )
                replayed += 1
        producer.flush()
    finally:
        consumer.close()

    return replayed