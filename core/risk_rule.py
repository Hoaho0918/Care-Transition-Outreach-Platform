from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import List
from schemas.canonical_event import CanonicalEvent, EventType

RISK_RULE_VERSION = "v1.0"

# ICD-10 prefix list for configured high-risk conditions (illustrative starting values)
HIGH_RISK_DX_PREFIXES = (
    "I50",    # Heart failure
    "J44",    # COPD
    "I21",    # Acute myocardial infarction
    "J18",    # Pneumonia
    "E11.2",  # Diabetes with complications
    "E11.6",  # Diabetes with other specified complications
    "N18",    # Chronic kidney disease
)


@dataclass
class RiskAssessment:
    is_high_risk: bool
    risk_rule_version: str
    risk_score: float
    risk_reason_codes: List[str]
    source_data_as_of: datetime


def evaluate_risk_rule_v1(
    discharge_event: CanonicalEvent,
    prior_events: List[CanonicalEvent],
) -> RiskAssessment:
    """
    Evaluates Risk Rule v1 strictly point-in-time as of discharge_event.event_time.
    """
    as_of = discharge_event.event_time
    payload = discharge_event.payload or {}
    reasons: List[str] = []

    # 1. Discharge or active diagnosis in configured condition list
    dx_codes = payload.get("diagnosis_codes", [])
    if any(
        any(str(dx).upper().startswith(prefix) for prefix in HIGH_RISK_DX_PREFIXES)
        for dx in dx_codes
    ):
        reasons.append("HIGH_RISK_CONDITION")

    # 2. At least one inpatient admission in the prior 180 days (excluding current encounter)
    lookback_start = as_of - timedelta(days=180)
    has_prior_admit = any(
        ev.event_type in (EventType.ADMIT, EventType.DISCHARGE)
        and ev.encounter_id != discharge_event.encounter_id
        and lookback_start <= ev.event_time < as_of
        for ev in prior_events
    )
    if has_prior_admit:
        reasons.append("PRIOR_ADMIT_180D")

    # 3. Age >= 65 with >= 5 active medications at discharge time
    age = payload.get("age", 0)
    active_meds = payload.get("active_medications_count", 0)
    if age >= 65 and active_meds >= 5:
        reasons.append("AGE_65_PLUS_POLYPHARMACY")

    is_high_risk = len(reasons) > 0
    score = round(len(reasons) * 33.33, 2) if is_high_risk else 0.0

    return RiskAssessment(
        is_high_risk=is_high_risk,
        risk_rule_version=RISK_RULE_VERSION,
        risk_score=min(score, 100.0),
        risk_reason_codes=reasons,
        source_data_as_of=as_of,
    )