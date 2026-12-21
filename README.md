# Care-Transition Outreach Platform

A payer-operated, event-driven platform that detects hospital discharges of high-risk plan members, triggers care-manager outreach within a 48-hour window, and tracks—with evidence and confidence levels—whether a post-discharge follow-up visit was completed [1, 2].

> **Scope & Disclaimer:** Built on **synthetic data** with **selected HIPAA Security Rule controls**; no clinical effect or compliance claim is made [1, 3, 4].

---

## Architecture Overview

<img width="1344" height="756" alt="fa3e761c-a9d2-448c-9c95-7670bee37c3c" src="https://github.com/user-attachments/assets/1470c667-d35e-4a52-898e-bbdbd2ccb981" />

The platform separates **real-time operational outreach** from **retrospective analytical measurement** so lakehouse failures never delay an outreach task [5, 6]:

- **Ingest & Broker:** Synthetic HIE ADT (HL7 v2), claims, enrollment, outreach, and optional provider feeds are published to Redpanda (Kafka API), keyed by `(source_system, source_patient_id)` [5, 7, 8]. Invalid payloads route to `dlq.v1` [4, 9].
- **Operational Core (PostgreSQL):** A Python consumer executes a single-transaction write path (`inbox` de-duplication -> immutable `event_log` -> eligibility filter & deterministic MPI -> `pg_advisory_xact_lock` per `member_key` -> two-stage ordering & deterministic case rebuild -> `followup_case`, `outreach_task`, `case_history`, `alert_history`, and pointer-only `outbox`) [7, 8, 10].
- **Workers:**
  - `NotificationWorker`: Polls `outbox` with `SELECT ... FOR UPDATE SKIP LOCKED`, dispatches pointer-only notifications using `notification_id` as the provider idempotency key, and reconciles `SENDING` states on crash recovery [10, 11].
  - `SweepWorker`: Advances time-driven transitions (`OUTREACH_OVERDUE`, unacknowledged SLA escalations, `AWAITING_CLAIM`, `CLOSED_UNCONFIRMED`) using `SKIP LOCKED` and idempotent `escalation_version` increments [12].
- **Analytical Lakehouse (Bronze / Silver / Gold):** A separate consumer group writes Bronze Parquet partitioned by `event_date` [4, 7, 13]. **DuckDB + dbt** runs claim-chain reconciliation (`silver_claim_chains`), retrospective 7-day/14-day follow-up measures with cohort maturity (`PROVISIONAL`, `MATURE`, `RESTATED`), cohort KPIs, and Output C high-risk worklists, verified by a daily stream-and-batch consistency test [14-16].

### Three Outputs, One Shared Model
| Output | Path | Purpose |
| :--- | :--- | :--- |
| **A: Discharge outreach required** | Stream (PostgreSQL) | Care-manager contact within 48 hours [15] |
| **B: Follow-up confirmation & gap report** | Batch, daily (DuckDB + dbt) | Apply claims/provider feeds, compute 7d/14d follow-up rates [6, 15] |
| **C: High-risk member worklist** | Batch, daily (DuckDB + dbt) | Prioritized open cases skipping active Output A encounters [15, 16] |

---

## Core Design Contracts

- **Two-Stage Event Ordering:** Stage 1 resolves revisions within `(source_system, source_record_id)` without comparing versions across systems; Stage 2 orders surviving events by `(event_time, domain_precedence, causation_chain, source_sequence, event_id)` [17, 18].
- **Evidence-Based Follow-Up:** Reported or scheduled visits (`REPORTED_SCHEDULED`) never resolve a case—only a confirmed outpatient claim (evaluated across the claim chain) or contracted provider attendance moves a case to `RESOLVED` [11, 19]. Unconfirmed cases past their visit date move to `AWAITING_CLAIM`, never "missed" [20].
- **Conservative Identity:** Unmatched or ambiguous patient identifiers are quarantined in `identity_quarantine` with zero outreach tasks created [8, 21].

---

## Repository Structure

```text
├── analytics/          # DuckDB loader, Bronze reconciliation, dbt Silver/Gold models & tests
├── benchmarks/         # Reproducible latency, throughput, and rebuild-cost benchmarks
├── core/               # Case rebuild, ordering, state machine, Risk Rule v1, MPI, operations
├── db/                 # PostgreSQL schema migrations (Stages 2–5)
├── docs/               # ADRs (docs/ADRS.md) and Threat Model (docs/THREAT_MODEL.md)
├── generators/         # Synthetic ADT, claims, enrollment, and chaos generators
├── ingest/             # Schema validator & DLQ routing
├── schemas/            # CanonicalEvent Pydantic model
├── sinks/              # Bronze Parquet sink
├── tests/              # Stage 2–7 gate tests (property, golden-path, crash matrix, dbt)
└── workers/            # NotificationWorker & SweepWorker
