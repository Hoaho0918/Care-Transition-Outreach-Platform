# Threat Model & Security Controls

> **Scope Note:** This platform uses **synthetic data** and **selected HIPAA Security Rule controls**, and **makes no compliance claim**.

## 1. Implemented Controls
* **Pointer-Only Notifications:** `outbox` payloads contain only `case_id` and a relative `/cases/{case_id}` link — no PHI or member identifiers leave the operational store in notification bodies.
* **Audit Logging:** `dashboard_audit_log` records `viewer_id`, `action`, `case_id`, and `viewed_at` for every worklist view, task claim, and acknowledgment.
* **Data Minimization & Restricted Retention:** Non-member payloads are never used to create operational cases; they remain in the restricted `event_log` only for the configurable retroactive-enrollment replay window.
* **Conservative Identity Quarantine:** Ambiguous or unmatched patient identifiers are routed to `identity_quarantine` with zero outreach tasks created, preventing cross-member PHI exposure from false merges.
* **Schema & Input Validation:** Malformed or incomplete payloads are rejected to `dlq.v1` before touching operational tables.

## 2. Threat Matrix
| Threat | Mitigation in Repo | Residual Risk / Notes |
| ------ | ------------------ | --------------------- |
| PHI leak in email/SMS alerts | Pointer-only `outbox` payloads (`case_id` + link) | Authenticated dashboard required to resolve `case_id` |
| Unauthorized worklist access | Role-based access & `dashboard_audit_log` | Full SSO / MFA deferred to production |
| Cross-member data leak via MPI | Deterministic matching only; ambiguous -> quarantine | Probabilistic matching deferred |
| Duplicate or dropped alerts on crash | `inbox` + single-txn `outbox` + `notification_id` key | Residual 1-duplicate risk if provider lacks idempotency and crashes before `SENT` |

## 3. Production-Gap Table (Deferred Controls)
| Control Area | Current MVP State | Required for Production |
| ------------ | ----------------- | ----------------------- |
| Authentication & Access | Local viewer ID + audit log | Enterprise SSO, RBAC with masking views, periodic access reviews |
| Transport & Secrets | Local Docker Compose / env DSN | TLS everywhere, managed KMS / secret store, automated key rotation |
| Governance & Legal | Synthetic data only | Retention enforcement, incident response runbooks, Business Associate Agreements (BAAs) |