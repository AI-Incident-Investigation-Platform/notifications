from datetime import datetime, timedelta
from uuid import UUID, uuid7

from sqlalchemy import delete, or_, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.db.dto.delivery import ClaimedDelivery, WebhookDelivery
from src.core.db.models import channels, deliveries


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

    async def add_webhook(self, hook_id: UUID, event_id: UUID, payload: dict[str, object]) -> None:
        await self._session.execute(
            insert(deliveries)
            .values(id=uuid7(), webhook_id=hook_id, source_event_id=event_id, payload=payload)
            .on_conflict_do_nothing()
        )

    async def add_test_webhook(self, hook_id: UUID, payload: dict[str, object]) -> None:
        await self._session.execute(
            insert(deliveries).values(
                id=uuid7(), webhook_id=hook_id, source_event_id=uuid7(), payload=payload
            )
        )

    async def add_telegram(
        self, channel_id: UUID, event_id: UUID, payload: dict[str, object]
    ) -> None:
        await self._session.execute(
            insert(deliveries)
            .values(id=uuid7(), channel_id=channel_id, source_event_id=event_id, payload=payload)
            .on_conflict_do_nothing()
        )

    async def claim(self, now: datetime) -> list[ClaimedDelivery]:
        rows = (
            await self._session.execute(
                select(deliveries)
                .where(
                    deliveries.c.status.in_(["pending", "failed"]),
                    deliveries.c.next_attempt_at <= now,
                    or_(deliveries.c.lease_until.is_(None), deliveries.c.lease_until < now),
                )
                .order_by(deliveries.c.next_attempt_at)
                .limit(20)
                .with_for_update(skip_locked=True)
            )
        ).mappings()
        claimed = []
        for row in rows:
            token = uuid7()
            await self._session.execute(
                update(deliveries)
                .where(deliveries.c.id == row["id"])
                .values(lease_token=token, lease_until=now + timedelta(seconds=30))
            )
            claimed.append(
                ClaimedDelivery(
                    row["id"],
                    token,
                    row["webhook_id"],
                    row["channel_id"],
                    row["payload"],
                    row["attempts"],
                )
            )
        return claimed

    async def finish(
        self,
        delivery: ClaimedDelivery,
        status: str,
        status_code: int | None,
        next_attempt_at: datetime | None,
    ) -> None:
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

    async def delete_member(self, project_id: UUID, user_id: UUID) -> None:
        await self._session.execute(
            delete(deliveries).where(
                deliveries.c.channel_id.in_(
                    select(channels.c.id).where(channels.c.user_id == user_id)
                ),
                deliveries.c.payload["project_id"].astext == str(project_id),
                deliveries.c.status != "delivered",
            )
        )

    async def delete_project(self, project_id: UUID) -> None:
        await self._session.execute(
            delete(deliveries).where(deliveries.c.payload["project_id"].astext == str(project_id))
        )
