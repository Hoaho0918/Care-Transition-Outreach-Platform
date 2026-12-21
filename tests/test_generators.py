from datetime import datetime, timedelta, timezone
from generators.synthetic_generators import (
    generate_enrollment_event,
    generate_adt_discharge_pair,
    generate_lagging_claim,
)
from generators.replayer import EventReplayer

now = datetime(2026, 12, 1, 10, 0, tzinfo=timezone.utc)
events = [
    generate_enrollment_event("PAT-1001", is_enrolled=True, effective_date=now - timedelta(days=90)),
    *generate_adt_discharge_pair("PAT-1001", "ENC-5001", admit_time=now - timedelta(days=3), discharge_time=now),
    generate_lagging_claim("PAT-1001", "ENC-5001-FU", service_date=now + timedelta(days=5), lag_days=20),
]

replayer = EventReplayer()
count = replayer.publish_events(events)
print(f"Published {count} synthetic events to Redpanda.")