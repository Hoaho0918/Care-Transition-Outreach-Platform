import json
import os
import resource
import statistics
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import psycopg

from core.case_rebuild import process_event_transaction
from core.ordering import order_events
from core.state_machine import derive_episode_state
from generators.synthetic_generators import (
    generate_adt_discharge_pair,
    generate_enrollment_event,
)
from schemas.canonical_event import CanonicalEvent, EventType, SourceSystem

DB_DSN = "postgresql://care_admin:care_dev_password@localhost:5432/care_transition"


def _percentile(sorted_vals: list[float], pct: float) -> float:
    if not sorted_vals:
        return 0.0
    idx = min(int(len(sorted_vals) * pct), len(sorted_vals) - 1)
    return sorted_vals[idx]


def _reset_bench_db(conn: psycopg.Connection, num_members: int) -> None:
    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute(
                """
                TRUNCATE TABLE
                    dashboard_audit_log, outbox, alert_history, outreach_task,
                    case_history, followup_case, identity_quarantine,
                    enrollment, member_crosswalk, event_log, inbox
                RESTART IDENTITY CASCADE
                """
            )
            rows = []
            for i in range(num_members):
                pat = f"PAT-B-{i}"
                mem = f"MEM-B-{i}"
                rows.append(("HIE", pat, mem, "exact_mrn", 1.000))
                rows.append(("enrollment", pat, mem, "exact_ssn_dob", 1.000))
            cur.executemany(
                """
                INSERT INTO member_crosswalk (
                    source_system, source_patient_id, member_key, link_reason, confidence
                )
                VALUES (%s, %s, %s, %s, %s)
                """,
                rows,
            )


def benchmark_discharge_to_task_latency(num_discharges: int = 100) -> dict:
    """
    Measures end-to-end discharge-to-task creation latency (p50, p95, p99) in ms
    across sequential PostgreSQL case transactions.
    """
    base = datetime(2026, 12, 1, 10, 0, tzinfo=timezone.utc)
    latencies_ms: list[float] = []

    with psycopg.connect(DB_DSN) as conn:
        _reset_bench_db(conn, num_discharges)

        for i in range(num_discharges):
            pat = f"PAT-B-{i}"
            enr = generate_enrollment_event(pat, True, base - timedelta(days=30))
            process_event_transaction(conn, enr)
            admit, disch = generate_adt_discharge_pair(
                pat, f"ENC-B-{i}", base - timedelta(days=2), base, high_risk_dx="I50.9"
            )
            process_event_transaction(conn, admit)

            t0 = time.perf_counter()
            process_event_transaction(conn, disch)
            t1 = time.perf_counter()
            latencies_ms.append((t1 - t0) * 1000.0)

    latencies_ms.sort()
    return {
        "discharges_measured": num_discharges,
        "p50_ms": round(statistics.median(latencies_ms), 2),
        "p95_ms": round(_percentile(latencies_ms, 0.95), 2),
        "p99_ms": round(_percentile(latencies_ms, 0.99), 2),
        "target_p95_ms": 5000.0,
    }


def benchmark_throughput_scaling() -> list[dict]:
    """
    Measures pure ordering + state derivation throughput at 1x (100), 10x (1,000),
    and 100x (10,000) event batches, plus peak RSS memory.
    """
    base = datetime(2026, 12, 1, 10, 0, tzinfo=timezone.utc)
    results = []

    for label, count in [("1x", 100), ("10x", 1000), ("100x", 10000)]:
        events = []
        for i in range(count):
            _, disch = generate_adt_discharge_pair(
                f"PAT-T-{i}", f"ENC-T-{i}", base - timedelta(days=2), base, high_risk_dx="I50.9"
            )
            events.append(disch)

        t0 = time.perf_counter()
        for ev in events:
            res = order_events([ev])
            derive_episode_state(res.ordered_events)
        elapsed = time.perf_counter() - t0

        results.append(
            {
                "scale": label,
                "events": count,
                "elapsed_sec": round(elapsed, 4),
                "events_per_sec": round(count / max(elapsed, 1e-6), 1),
            }
        )

    return results


def benchmark_rebuild_cost() -> list[dict]:
    """
    Benchmarks full episode rebuild cost at 100, 1,000, and 20,000 events per member
    (Section 16A.8) to evaluate whether checkpointed incremental rebuild is required.
    """
    base = datetime(2026, 12, 1, 10, 0, tzinfo=timezone.utc)
    results = []

    for n_events in [100, 1000, 20000]:
        events: list[CanonicalEvent] = [
            generate_enrollment_event("PAT-R", True, base - timedelta(days=365)),
            *generate_adt_discharge_pair("PAT-R", "ENC-R", base - timedelta(days=2), base, high_risk_dx="I50.9"),
        ]
        for idx in range(n_events - 3):
            events.append(
                CanonicalEvent(
                    event_id=f"ev-r-{n_events}-{idx}",
                    source_record_id=f"OUT-R-{idx}",
                    source_system=SourceSystem.OUTREACH,
                    source_patient_id="PAT-R",
                    encounter_id="ENC-R",
                    event_type=EventType.OUTREACH_ATTEMPT,
                    event_time=base + timedelta(minutes=idx + 1),
                    payload={"outcome": "NO_ANSWER"},
                )
            )

        t0 = time.perf_counter()
        ordered = order_events(events)
        derive_episode_state(ordered.ordered_events)
        elapsed_ms = (time.perf_counter() - t0) * 1000.0

        results.append(
            {
                "events_per_member": n_events,
                "rebuild_ms": round(elapsed_ms, 2),
                "needs_checkpointing": elapsed_ms > 1000.0,
            }
        )

    return results


def scenario_impact_estimate() -> dict:
    """
    Conditional scenario estimate (Section 13.5) — not an observed clinical effect.
    avoided_readmissions = outreach_reached * visit_uplift * readmit_reduction
    """
    outreach_reached = 1000
    avg_readmission_cost_usd = 15000

    scenarios = {}
    for name, uplift, reduction in [
        ("low", 0.05, 0.10),
        ("base", 0.12, 0.18),
        ("high", 0.20, 0.25),
    ]:
        avoided = outreach_reached * uplift * reduction
        savings = avoided * avg_readmission_cost_usd
        scenarios[name] = {
            "outreach_reached_members": outreach_reached,
            "assumed_visit_completion_uplift": uplift,
            "assumed_readmission_reduction": reduction,
            "avg_readmission_cost_usd": avg_readmission_cost_usd,
            "estimated_avoided_readmissions": round(avoided, 1),
            "estimated_gross_savings_usd": round(savings, 2),
        }
    return scenarios


def main() -> None:
    report = {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "test_conditions": {
            "data_source": "synthetic",
            "environment": "local_docker_postgres_plus_python",
            "claims_lag_assumption_days": 30,
        },
        "latency_benchmark": benchmark_discharge_to_task_latency(100),
        "throughput_scaling": benchmark_throughput_scaling(),
        "episode_rebuild_cost": benchmark_rebuild_cost(),
        "peak_memory_kb": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
        "conditional_impact_estimate": scenario_impact_estimate(),
    }

    Path("benchmarks").mkdir(exist_ok=True)
    out_path = Path("benchmarks/results.json")
    out_path.write_text(json.dumps(report, indent=2))
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main() 