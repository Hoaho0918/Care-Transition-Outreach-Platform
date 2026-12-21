from datetime import datetime, timezone
from schemas.canonical_event import CanonicalEvent, SourceSystem, EventType


def test_deterministic_hash_matches_enum_and_str():
    id_from_enum = CanonicalEvent.generate_event_id(
        source_system=SourceSystem.HIE,
        source_message_id="MSG-99201",
        event_type=EventType.DISCHARGE,
        source_version=1,
    )
    id_from_str = CanonicalEvent.generate_event_id(
        source_system="HIE",
        source_message_id="MSG-99201",
        event_type="DISCHARGE",
        source_version=1,
    )
    assert id_from_enum == id_from_str


def test_naive_timestamp_normalized_to_utc():
    event = CanonicalEvent(
        event_id="abc123",
        source_record_id="ENC-4401",
        source_system=SourceSystem.HIE,
        source_patient_id="PAT-8812",
        encounter_id="HIE:ENC-4401",
        event_type=EventType.DISCHARGE,
        event_time="2026-12-17T14:30:00",  # naive ISO string
    )
    assert event.event_time.tzinfo == timezone.utc
