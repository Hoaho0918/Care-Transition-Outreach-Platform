import hashlib
import json
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Dict, Optional
from pydantic import BaseModel, Field, field_validator


class SourceSystem(str, Enum):
    HIE = "HIE"
    CLAIMS = "claims"
    ENROLLMENT = "enrollment"
    PROVIDER_FEED = "provider_feed"
    OUTREACH = "outreach"


class EventType(str, Enum):
    ADMIT = "ADMIT"
    DISCHARGE = "DISCHARGE"
    DISCHARGE_CANCELLED = "DISCHARGE_CANCELLED"
    DISCHARGE_CORRECTED = "DISCHARGE_CORRECTED"
    ENROLLMENT_CHANGE = "ENROLLMENT_CHANGE"
    CLAIM_VISIT = "CLAIM_VISIT"
    CLAIM_ADJUSTED = "CLAIM_ADJUSTED"
    CLAIM_REVERSED = "CLAIM_REVERSED"
    PROVIDER_APPT_BOOKED = "PROVIDER_APPT_BOOKED"
    PROVIDER_APPT_CANCELLED = "PROVIDER_APPT_CANCELLED"
    PROVIDER_APPT_ATTENDED = "PROVIDER_APPT_ATTENDED"
    OUTREACH_ATTEMPT = "OUTREACH_ATTEMPT"
    OUTREACH_OUTCOME = "OUTREACH_OUTCOME"
    READMIT = "READMIT"


class CanonicalEvent(BaseModel):
    event_id: str
    source_record_id: str
    source_system: SourceSystem
    source_patient_id: str
    encounter_id: str
    event_type: EventType
    event_time: datetime
    ingested_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    source_version: int = 1
    source_sequence: Optional[int] = None
    causation_id: Optional[str] = None
    correlation_id: Optional[str] = None
    payload: Dict[str, Any] = Field(default_factory=dict)

    @staticmethod
    def generate_event_id(
        source_system: str | SourceSystem,
        source_message_id: Optional[str],
        event_type: str | EventType,
        source_version: int = 1,
        source_record_id: Optional[str] = None,
        fallback_payload: Optional[Dict[str, Any]] = None,
    ) -> str:
        """
        Calculates deterministic event_id = hash(source_system, source_message_id, event_type, source_version).
        Uses source_record_id + canonical payload fallback when source_message_id is absent.
        """
        sys_val = source_system.value if isinstance(source_system, Enum) else str(source_system)
        evt_val = event_type.value if isinstance(event_type, Enum) else str(event_type)

        if source_message_id:
            raw_key = f"{sys_val}:{source_message_id}:{evt_val}:{source_version}"
        else:
            rec_val = source_record_id or ""
            payload_str = json.dumps(fallback_payload or {}, sort_keys=True, default=str)
            raw_key = f"{sys_val}:{rec_val}:{evt_val}:{source_version}:{payload_str}"

        return hashlib.sha256(raw_key.encode("utf-8")).hexdigest()

    @field_validator("event_time", "ingested_at", mode="before")
    @classmethod
    def ensure_timezone(cls, value: Any) -> datetime:
        if isinstance(value, str):
            dt = datetime.fromisoformat(value)
        elif isinstance(value, datetime):
            dt = value
        else:
            raise ValueError(f"Invalid datetime value: {value!r}")

        if dt.tzinfo is None:
            return dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
