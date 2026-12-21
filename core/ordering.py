from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Dict, List, Tuple

from schemas.canonical_event import CanonicalEvent, EventType


# Lower rank = applied earlier at the same timestamp
DOMAIN_PRECEDENCE: Dict[EventType, int] = {
    EventType.ENROLLMENT_CHANGE: 10,
    EventType.ADMIT: 20,
    EventType.DISCHARGE: 30,
    EventType.DISCHARGE_CORRECTED: 40,
    EventType.DISCHARGE_CANCELLED: 45,
    EventType.PROVIDER_APPT_BOOKED: 50,
    EventType.OUTREACH_ATTEMPT: 60,
    EventType.OUTREACH_OUTCOME: 70,
    EventType.PROVIDER_APPT_CANCELLED: 75,
    EventType.PROVIDER_APPT_ATTENDED: 80,
    EventType.CLAIM_VISIT: 85,
    EventType.CLAIM_ADJUSTED: 86,
    EventType.CLAIM_REVERSED: 87,
    EventType.READMIT: 90,
}


@dataclass
class OrderingResult:
    ordered_events: List[CanonicalEvent]
    superseded_by_map: Dict[str, str]  # {superseded_event_id: winning_event_id}


def resolve_revisions(events: List[CanonicalEvent]) -> Tuple[List[CanonicalEvent], Dict[str, str]]:
    """
    Stage 1: Group by (source_system, source_record_id) and pick the authoritative revision
    using (source_version, source_sequence, ingested_at, event_id).
    """
    groups: Dict[Tuple[str, str], List[CanonicalEvent]] = defaultdict(list)
    for ev in events:
        groups[(ev.source_system.value, ev.source_record_id)].append(ev)

    survivors: List[CanonicalEvent] = []
    superseded_by_map: Dict[str, str] = {}

    for _, group in groups.items():
        # Highest revision wins; event_id breaks ties deterministically
        sorted_revs = sorted(
            group,
            key=lambda e: (
                e.source_version,
                e.source_sequence if e.source_sequence is not None else -1,
                e.ingested_at,
                e.event_id,
            ),
            reverse=True,
        )
        winner = sorted_revs[0]
        survivors.append(winner)

        for loser in sorted_revs[1:]:
            superseded_by_map[loser.event_id] = winner.event_id

    return survivors, superseded_by_map


def _causation_depth(ev: CanonicalEvent, by_id: Dict[str, CanonicalEvent], visited: set | None = None) -> int:
    """Computes causation chain depth so responses/corrections sort after their targets."""
    if not ev.causation_id or ev.causation_id not in by_id:
        return 0
    seen = visited or set()
    if ev.event_id in seen:
        return 0
    seen.add(ev.event_id)
    return 1 + _causation_depth(by_id[ev.causation_id], by_id, seen)


def order_events(events: List[CanonicalEvent]) -> OrderingResult:
    """
    Runs Stage 1 (revision resolution) followed by Stage 2 (domain-precedence ordering).
    """
    survivors, superseded_by_map = resolve_revisions(events)
    by_id = {ev.event_id: ev for ev in survivors}

    def sort_key(ev: CanonicalEvent):
        # Ensure timezone-aware UTC comparison
        ev_time = ev.event_time.astimezone(timezone.utc) if ev.event_time.tzinfo else ev.event_time.replace(tzinfo=timezone.utc)
        precedence = DOMAIN_PRECEDENCE.get(ev.event_type, 100)
        causation_depth = _causation_depth(ev, by_id)
        seq = ev.source_sequence if ev.source_sequence is not None else 0
        return (ev_time, precedence, causation_depth, seq, ev.event_id)

    ordered = sorted(survivors, key=sort_key)
    return OrderingResult(ordered_events=ordered, superseded_by_map=superseded_by_map)
