from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from typing import List, Optional

from core.risk_rule import RiskAssessment, evaluate_risk_rule_v1
from schemas.canonical_event import CanonicalEvent, EventType

MAX_NO_ANSWER_ATTEMPTS = 3


@dataclass
class DerivedCaseState:
    case_status: str = "PENDING"
    evidence_status: str = "NO_EVIDENCE"
    eligibility_status: str = "UNKNOWN"
    outcome_class: Optional[str] = None
    discharge_time: Optional[datetime] = None
    scheduled_visit_date: Optional[date] = None
    confirmed_service_date: Optional[date] = None
    escalation_version: int = 0
    needs_outreach_task: bool = False
    risk: Optional[RiskAssessment] = None
    trigger_event_id: Optional[str] = None
    trigger_event_ids: List[str] = field(default_factory=list)


def derive_episode_state(
    ordered_events: List[CanonicalEvent],
    prior_member_events: Optional[List[CanonicalEvent]] = None,
) -> DerivedCaseState:
    """
    Pure function deriving operational case_status, evidence_status, outcome_class,
    and Risk Rule v1 assessment from the ordered event log for one episode.
    """
    state = DerivedCaseState()
    prior_events = prior_member_events or []

    is_enrolled = False
    eff_date: Optional[date] = None
    term_date: Optional[date] = None
    no_answer_count = 0

    # Track claim chains keyed by source_record_id (claim ID)
    active_confirming_claims: dict[str, date] = {}
    provider_confirmed_date: Optional[date] = None

    for ev in ordered_events:
        state.trigger_event_id = ev.event_id
        state.trigger_event_ids.append(ev.event_id)
        payload = ev.payload or {}

        # 1. Enrollment
        if ev.event_type == EventType.ENROLLMENT_CHANGE:
            eff_date = date.fromisoformat(payload["effective_date"])
            term_raw = payload.get("termination_date")
            term_date = date.fromisoformat(term_raw) if term_raw else None
            is_enrolled = bool(payload.get("enrolled", True))

        # 2. Discharge / Discharge Correction
        elif ev.event_type in (EventType.DISCHARGE, EventType.DISCHARGE_CORRECTED):
            state.discharge_time = ev.event_time
            d_date = ev.event_time.date()
            eligible = (
                is_enrolled
                and eff_date is not None
                and eff_date <= d_date
                and (term_date is None or term_date >= d_date)
            )
            if not eligible:
                state.eligibility_status = "INELIGIBLE"
                state.case_status = "DROPPED"
                state.needs_outreach_task = False
                continue

            state.eligibility_status = "ELIGIBLE"
            state.risk = evaluate_risk_rule_v1(ev, prior_events)

            if not state.risk.is_high_risk:
                state.case_status = "NOT_HIGH_RISK"
                state.needs_outreach_task = False
            else:
                if state.case_status in ("PENDING", "DROPPED", "NOT_HIGH_RISK", "INVALIDATED"):
                    state.case_status = "CASE_OPEN"
                state.needs_outreach_task = True

        # 3. Discharge Cancelled
        elif ev.event_type == EventType.DISCHARGE_CANCELLED:
            state.case_status = "INVALIDATED"
            state.outcome_class = None
            state.needs_outreach_task = False

        # Skip further workflow transitions if dropped, not high risk, or invalidated
        elif state.case_status in ("DROPPED", "NOT_HIGH_RISK", "INVALIDATED"):
            continue

        # 4. Readmission
        elif ev.event_type == EventType.READMIT:
            if state.case_status != "RESOLVED":
                state.case_status = "CLOSED_READMITTED"
                state.outcome_class = "READMITTED_BEFORE_FOLLOWUP"

        # 5. Outreach Outcomes & Attempts
        elif ev.event_type == EventType.OUTREACH_ATTEMPT:
            if payload.get("outcome") == "NO_ANSWER":
                no_answer_count += 1
                if no_answer_count >= MAX_NO_ANSWER_ATTEMPTS and state.case_status == "CASE_OPEN":
                    state.case_status = "ESCALATED"
                    state.escalation_version += 1

        elif ev.event_type == EventType.OUTREACH_OUTCOME:
            outcome = payload.get("outcome")
            if outcome == "REACHED_VISIT_BOOKED":
                visit_raw = payload.get("scheduled_visit_date")
                state.scheduled_visit_date = date.fromisoformat(visit_raw) if visit_raw else None
                if state.evidence_status == "NO_EVIDENCE":
                    state.evidence_status = "REPORTED_SCHEDULED"
                if state.case_status in ("CASE_OPEN", "ACTION_REQUIRED", "ESCALATED", "OUTREACH_OVERDUE"):
                    state.case_status = "AWAITING_VISIT"
            elif outcome == "REACHED_NO_VISIT":
                if state.case_status in ("CASE_OPEN", "AWAITING_VISIT", "ESCALATED", "OUTREACH_OVERDUE"):
                    state.case_status = "ACTION_REQUIRED"
            elif outcome == "NO_ANSWER":
                no_answer_count += 1
                if no_answer_count >= MAX_NO_ANSWER_ATTEMPTS and state.case_status == "CASE_OPEN":
                    state.case_status = "ESCALATED"
                    state.escalation_version += 1
            elif outcome == "REFUSED":
                state.case_status = "CLOSED_REFUSED"
                state.outcome_class = "REFUSED"

        # 6. Provider Appointment Feed (optional contracted feed)
        elif ev.event_type == EventType.PROVIDER_APPT_BOOKED:
            visit_raw = payload.get("scheduled_visit_date")
            state.scheduled_visit_date = date.fromisoformat(visit_raw) if visit_raw else None
            if state.evidence_status == "NO_EVIDENCE":
                state.evidence_status = "REPORTED_SCHEDULED"
            if state.case_status == "CASE_OPEN":
                state.case_status = "AWAITING_VISIT"

        elif ev.event_type == EventType.PROVIDER_APPT_CANCELLED:
            # Late cancellation moves AWAITING_VISIT back to ACTION_REQUIRED & escalates
            if state.evidence_status in ("NO_EVIDENCE", "REPORTED_SCHEDULED"):
                state.evidence_status = "REPORTED_CANCELLED"
            if state.case_status in ("AWAITING_VISIT", "AWAITING_CLAIM"):
                state.case_status = "ACTION_REQUIRED"
                state.escalation_version += 1

        elif ev.event_type == EventType.PROVIDER_APPT_ATTENDED:
            svc_raw = payload.get("service_date") or ev.event_time.date().isoformat()
            provider_confirmed_date = date.fromisoformat(svc_raw)

        # 7. Claims Lifecycle (Visit, Adjusted, Reversed)
        elif ev.event_type in (EventType.CLAIM_VISIT, EventType.CLAIM_ADJUSTED):
            adj_status = payload.get("adjudication_status", "ACCEPTED")
            # Clinical/coverage denials are not evidence; accepted claims confirm
            if adj_status == "ACCEPTED":
                svc_raw = payload.get("service_date") or ev.event_time.date().isoformat()
                active_confirming_claims[ev.source_record_id] = date.fromisoformat(svc_raw)
            elif adj_status == "DENIED_CLINICAL":
                active_confirming_claims.pop(ev.source_record_id, None)

        elif ev.event_type == EventType.CLAIM_REVERSED:
            target_claim_id = payload.get("reversal_reference") or ev.source_record_id
            active_confirming_claims.pop(target_claim_id, None)

        # Re-evaluate confirmation after any claim or provider attendance change
        if ev.event_type in (
            EventType.PROVIDER_APPT_ATTENDED,
            EventType.CLAIM_VISIT,
            EventType.CLAIM_ADJUSTED,
            EventType.CLAIM_REVERSED,
        ):
            all_confirmed_dates = list(active_confirming_claims.values())
            if provider_confirmed_date:
                all_confirmed_dates.append(provider_confirmed_date)

            if all_confirmed_dates and state.discharge_time is not None:
                earliest_svc = min(all_confirmed_dates)
                state.confirmed_service_date = earliest_svc
                days_after_discharge = (earliest_svc - state.discharge_time.date()).days

                if days_after_discharge <= 7:
                    state.evidence_status = "CONFIRMED_COMPLETE"
                    state.outcome_class = "FOLLOWUP_7D"
                elif days_after_discharge <= 14:
                    state.evidence_status = "CONFIRMED_COMPLETE_LATE"
                    state.outcome_class = "FOLLOWUP_8_14D"
                else:
                    state.evidence_status = "CONFIRMED_COMPLETE_LATE"
                    state.outcome_class = "FOLLOWUP_LATE"

                if state.case_status != "CLOSED_UNCONFIRMED":
                    state.case_status = "RESOLVED"
            else:
                # Confirmation was removed by a claim reversal -> reopen from RESOLVED
                state.confirmed_service_date = None
                if state.case_status == "RESOLVED":
                    state.evidence_status = (
                        "REPORTED_SCHEDULED" if state.scheduled_visit_date else "NO_EVIDENCE"
                    )
                    state.case_status = "ACTION_REQUIRED"
                    state.outcome_class = None
                    state.escalation_version += 1

    return state