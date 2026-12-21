import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Optional, Protocol

import psycopg


@dataclass
class ProviderSendResult:
    accepted: bool
    provider_ref: Optional[str] = None
    error: Optional[str] = None


class NotificationProvider(Protocol):
    supports_idempotency: bool

    def send(
        self,
        notification_id: str,
        notification_type: str,
        payload: dict,
    ) -> ProviderSendResult:
        ...

    def lookup_by_notification_id(self, notification_id: str) -> Optional[str]:
        ...


class SimulatedNotificationProvider:
    """
    Local simulated provider that honors notification_id as an idempotency key.
    """

    def __init__(self, supports_idempotency: bool = True) -> None:
        self.supports_idempotency = supports_idempotency
        self.sent_log: dict[str, str] = {}
        self.send_attempts: list[str] = []

    def send(
        self,
        notification_id: str,
        notification_type: str,
        payload: dict,
    ) -> ProviderSendResult:
        self.send_attempts.append(notification_id)
        if self.supports_idempotency and notification_id in self.sent_log:
            return ProviderSendResult(
                accepted=True,
                provider_ref=self.sent_log[notification_id],
            )
        ref = f"prov-ref-{notification_id[:12]}"
        self.sent_log[notification_id] = ref
        return ProviderSendResult(accepted=True, provider_ref=ref)

    def lookup_by_notification_id(self, notification_id: str) -> Optional[str]:
        return self.sent_log.get(notification_id)


class NotificationWorker:
    def __init__(
        self,
        db_dsn: str = "postgresql://care_admin:care_dev_password@localhost:5432/care_transition",
        provider: Optional[NotificationProvider] = None,
        base_backoff_seconds: int = 5,
        max_attempts: int = 5,
    ) -> None:
        self.db_dsn = db_dsn
        self.provider = provider or SimulatedNotificationProvider()
        self.base_backoff_seconds = base_backoff_seconds
        self.max_attempts = max_attempts

    def process_one(self, conn: psycopg.Connection) -> bool:
        """
        Claims one due outbox row with FOR UPDATE SKIP LOCKED, dispatches it,
        and updates its delivery status. Returns True if a row was processed.
        """
        with conn.transaction():
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT notification_id, notification_type, payload, attempts, status
                    FROM outbox
                    WHERE status IN ('PENDING', 'FAILED', 'SENDING')
                      AND next_attempt_at <= NOW()
                    ORDER BY created_at ASC
                    FOR UPDATE SKIP LOCKED
                    LIMIT 1
                    """
                )
                row = cur.fetchone()
                if row is None:
                    return False

                notification_id, notification_type, payload, attempts, current_status = row

                # Reconcile prior SENDING state if provider does not support idempotency
                if current_status == "SENDING" and not self.provider.supports_idempotency:
                    existing_ref = self.provider.lookup_by_notification_id(notification_id)
                    if existing_ref:
                        cur.execute(
                            """
                            UPDATE outbox
                            SET status = 'SENT',
                                provider_ref = %s,
                                sent_at = NOW(),
                                last_error = NULL
                            WHERE notification_id = %s
                            """,
                            (existing_ref, notification_id),
                        )
                        return True

                # Transition to SENDING before external call
                cur.execute(
                    """
                    UPDATE outbox
                    SET status = 'SENDING',
                        attempts = attempts + 1
                    WHERE notification_id = %s
                    """,
                    (notification_id,),
                )

        # External send outside the row-claim transaction, or reconcile on failure
        try:
            result = self.provider.send(
                notification_id=notification_id,
                notification_type=notification_type,
                payload=payload,
            )
        except Exception as exc:
            result = ProviderSendResult(accepted=False, error=str(exc))

        with conn.transaction():
            with conn.cursor() as cur:
                if result.accepted:
                    cur.execute(
                        """
                        UPDATE outbox
                        SET status = 'SENT',
                            provider_ref = %s,
                            sent_at = NOW(),
                            last_error = NULL
                        WHERE notification_id = %s
                        """,
                        (result.provider_ref, notification_id),
                    )
                else:
                    next_attempt_num = attempts + 1
                    backoff_sec = self.base_backoff_seconds * (2 ** min(next_attempt_num - 1, 6))
                    next_retry = datetime.now(timezone.utc) + timedelta(seconds=backoff_sec)
                    new_status = "FAILED" if next_attempt_num < self.max_attempts else "FAILED"
                    cur.execute(
                        """
                        UPDATE outbox
                        SET status = %s,
                            next_attempt_at = %s,
                            last_error = %s
                        WHERE notification_id = %s
                        """,
                        (new_status, next_retry, result.error or "Send failed", notification_id),
                    )

        return True

    def run(self, max_idle_cycles: Optional[int] = None, poll_interval: float = 0.5) -> int:
        processed = 0
        idle = 0
        with psycopg.connect(self.db_dsn) as conn:
            while True:
                did_work = self.process_one(conn)
                if did_work:
                    processed += 1
                    idle = 0
                else:
                    idle += 1
                    if max_idle_cycles is not None and idle >= max_idle_cycles:
                        break
                    time.sleep(poll_interval)
        return processed
