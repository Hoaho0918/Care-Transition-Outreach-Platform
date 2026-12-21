import random
from datetime import datetime, timedelta, timezone
from typing import List
from schemas.canonical_event import CanonicalEvent, SourceSystem, EventType


def generate_enrollment_event(
    patient_id: str,
    is_enrolled: bool,
    effective_date: datetime,
) -> CanonicalEvent:
    """Generates an enrollment coverage event (includes non-members when is_enrolled=False)."""
    msg_id = f"ENR-{patient_id}-1"
    return CanonicalEvent(
        event_id=CanonicalEvent.generate_event_id(
            SourceSystem.ENROLLMENT.value, msg_id, EventType.ENROLLMENT_CHANGE.value, 1
        ),
        source_record_id=f"COV-{patient_id}",
        source_system=SourceSystem.ENROLLMENT,
        source_patient_id=patient_id,
        encounter_id=f"COV-{patient_id}",
        event_type=EventType.ENROLLMENT_CHANGE,
        event_time=effective_date,
        payload={
            "enrolled": is_enrolled,
            "effective_date": effective_date.date().isoformat(),
            "recorded_date": datetime.now(timezone.utc).date().isoformat(),
        },
    )


def generate_adt_discharge_pair(
    patient_id: str,
    encounter_id: str,
    admit_time: datetime,
    discharge_time: datetime,
    high_risk_dx: str = "I50.9",  # Heart failure example
) -> List[CanonicalEvent]:
    """Generates an HL7 A01 ADMIT and A03 DISCHARGE event pair."""
    admit_ev = CanonicalEvent(
        event_id=CanonicalEvent.generate_event_id(
            SourceSystem.HIE.value, f"{encounter_id}-A01", EventType.ADMIT.value, 1
        ),
        source_record_id=encounter_id,
        source_system=SourceSystem.HIE,
        source_patient_id=patient_id,
        encounter_id=encounter_id,
        event_type=EventType.ADMIT,
        event_time=admit_time,
        payload={"hl7_type": "A01", "facility": "General Hospital"},
    )

    discharge_ev = CanonicalEvent(
        event_id=CanonicalEvent.generate_event_id(
            SourceSystem.HIE.value, f"{encounter_id}-A03", EventType.DISCHARGE.value, 1
        ),
        source_record_id=encounter_id,
        source_system=SourceSystem.HIE,
        source_patient_id=patient_id,
        encounter_id=encounter_id,
        event_type=EventType.DISCHARGE,
        event_time=discharge_time,
        payload={
            "hl7_type": "A03",
            "discharge_disposition": "Home",
            "diagnosis_codes": [high_risk_dx],
        },
    )
    return [admit_ev, discharge_ev]


def generate_lagging_claim(
    patient_id: str,
    encounter_id: str,
    service_date: datetime,
    lag_days: int = 18,
    claim_type: EventType = EventType.CLAIM_VISIT,
    version: int = 1,
    causation_id: str | None = None,
) -> CanonicalEvent:
    """
    Generates an outpatient claim event with configurable lag.
    Claims service dates are date-only in the member's time zone.
    """
    claim_id = f"CLM-{encounter_id}"
    # Place date-only service date at a documented point in the day (midnight UTC)
    normalized_service_dt = service_date.replace(hour=0, minute=0, second=0, microsecond=0, tzinfo=timezone.utc)
    simulated_arrival = normalized_service_dt + timedelta(days=lag_days)

    return CanonicalEvent(
        event_id=CanonicalEvent.generate_event_id(
            SourceSystem.CLAIMS.value, f"{claim_id}-v{version}", claim_type.value, version
        ),
        source_record_id=claim_id,
        source_system=SourceSystem.CLAIMS,
        source_patient_id=patient_id,
        encounter_id=encounter_id,
        event_type=claim_type,
        event_time=normalized_service_dt,
        ingested_at=simulated_arrival,
        source_version=version,
        causation_id=causation_id,
        payload={
            "service_date": normalized_service_dt.date().isoformat(),
            "time_precision": "date_only",
            "simulated_lag_days": lag_days,
        },
    )