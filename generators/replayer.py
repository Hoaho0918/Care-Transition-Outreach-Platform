import json
import random
from typing import List
from confluent_kafka import Producer
from schemas.canonical_event import CanonicalEvent, SourceSystem

TOPIC_MAP = {
    SourceSystem.HIE: "hie.adt.v1",
    SourceSystem.CLAIMS: "claims.v1",
    SourceSystem.ENROLLMENT: "enrollment.v1",
    SourceSystem.OUTREACH: "outreach.v1",
}


class EventReplayer:
    def __init__(self, bootstrap_servers: str = "localhost:9092"):
        self.producer = Producer({"bootstrap.servers": bootstrap_servers})

    def publish_events(
        self,
        events: List[CanonicalEvent],
        inject_duplicates: bool = False,
        shuffle_order: bool = False,
    ) -> int:
        """
        Streams events into Redpanda keyed by (source_system, source_patient_id).
        Optionally injects out-of-order delivery or duplicates for chaos testing.
        """
        stream = sorted(events, key=lambda e: e.event_time)

        if shuffle_order:
            random.shuffle(stream)

        if inject_duplicates and stream:
            # Duplicate a random event to test downstream inbox idempotency
            stream.append(random.choice(stream))

        sent_count = 0
        for ev in stream:
            topic = TOPIC_MAP.get(ev.source_system)
            if not topic:
                continue

            # Key strictly by (source_system, source_patient_id)
            partition_key = f"{ev.source_system.value}:{ev.source_patient_id}"
            payload_bytes = ev.model_dump_json().encode("utf-8")

            self.producer.produce(
                topic=topic,
                key=partition_key.encode("utf-8"),
                value=payload_bytes,
            )
            sent_count += 1

        self.producer.flush()
        return sent_count