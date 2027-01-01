from datetime import datetime, timedelta
from uuid import UUID, uuid7

from sqlalchemy import bindparam, delete, func, or_, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.db.dto.delivery import ClaimedDelivery, WebhookDelivery
from src.core.db.models import deliveries


class DeliveryRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def for_webhook(self, hook_id: UUID) -> list[WebhookDelivery]:
        result = await self._session.execute(
            select(
                deliveries.c.id,
                deliveries.c.webhook_id,
                deliveries.c.source_event_id.label("event_id"),
                deliveries.c.status,
                deliveries.c.attempts,
                deliveries.c.last_status_code,
                deliveries.c.next_attempt_at,
                deliveries.c.created_at,
            )
            .where(deliveries.c.webhook_id == hook_id)
            .order_by(deliveries.c.created_at.desc())
            .limit(100)
        )
        return [WebhookDelivery(**row) for row in result.mappings()]

    async def add_webhooks(
        self, hook_ids: tuple[UUID, ...], event_id: UUID, payload: dict[str, object]
    ) -> None:
        body = bindparam("event_body", payload, type_=deliveries.c.payload.type)
        await self._session.execute(
            insert(deliveries)
            .values(
                [
                    {
                        "id": uuid7(),
                        "webhook_id": hook_id,
                        "source_event_id": event_id,
                        "payload": body,
                    }
                    for hook_id in hook_ids
                ]
            )
            .on_conflict_do_nothing()
        )

    async def add_test_webhook(self, hook_id: UUID, payload: dict[str, object]) -> None:
        await self._session.execute(
            insert(deliveries).values(
                id=uuid7(), webhook_id=hook_id, source_event_id=uuid7(), payload=payload
            )
        )

    async def next_delay(self) -> float | None:
        c = deliveries.c
        deadline = func.min(func.greatest(c.next_attempt_at, c.lease_until))
        delay = await self._session.scalar(
            select(deadline - func.now()).where(
                c.webhook_id.is_not(None),
                c.status.in_(["pending", "failed"]),
                c.next_attempt_at.is_not(None),
            )
        )
        return None if delay is None else max(0.05, delay.total_seconds())

    async def claim(self) -> list[ClaimedDelivery]:
        c = deliveries.c
        now = func.statement_timestamp()
        due = (
            select(c.id)
            .where(
                c.webhook_id.is_not(None),
                c.status.in_(["pending", "failed"]),
                c.next_attempt_at <= now,
                or_(c.lease_until.is_(None), c.lease_until < now),
            )
            .order_by(c.next_attempt_at)
            .limit(20)
            .with_for_update(skip_locked=True)
            .cte("due")
        )
        leased = (
            update(deliveries)
            .where(c.id == due.c.id)
            .values(lease_token=func.gen_random_uuid(), lease_until=now + timedelta(seconds=30))
            .returning(
                c.id,
                c.lease_token.label("token"),
                c.webhook_id,
                c.payload,
                c.attempts,
                c.next_attempt_at,
            )
            .cte("leased")
        )
        # UPDATE RETURNING не гарантирует порядок выдачи.
        batch = leased.c
        rows = await self._session.execute(
            select(batch.id, batch.token, batch.webhook_id, batch.payload, batch.attempts).order_by(
                batch.next_attempt_at
            )
        )
        return [ClaimedDelivery(**row) for row in rows.mappings()]

    async def finish(
        self,
        delivery: ClaimedDelivery,
        status: str,
        status_code: int | None,
        retry_after: timedelta | None,
    ) -> None:
        next_attempt_at = (
            func.statement_timestamp() + retry_after if retry_after is not None else None
        )
        await self._session.execute(
            update(deliveries)
            .where(deliveries.c.id == delivery.id, deliveries.c.lease_token == delivery.token)
            .values(
                status=status,
                attempts=delivery.attempts + 1,
                last_status_code=status_code,
                next_attempt_at=next_attempt_at,
                lease_token=None,
                lease_until=None,
            )
        )

    async def delete_expired(self, before: datetime) -> None:
        await self._session.execute(delete(deliveries).where(deliveries.c.created_at < before))

    async def delete_project(self, project_id: UUID) -> None:
        await self._session.execute(
            delete(deliveries).where(deliveries.c.payload["project_id"].astext == str(project_id))
        )
