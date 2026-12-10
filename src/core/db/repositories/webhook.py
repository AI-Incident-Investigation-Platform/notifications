from uuid import UUID

from sqlalchemy import delete, insert, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.db.dto.webhook import WebhookInfo
from src.core.db.models import webhooks

PUBLIC_COLUMNS = (
    webhooks.c.id,
    webhooks.c.project_id,
    webhooks.c.url,
    webhooks.c.events,
    webhooks.c.active,
    webhooks.c.created_at,
)


class WebhookRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def for_project(self, project_id: UUID) -> list[WebhookInfo]:
        result = await self._session.execute(
            select(*PUBLIC_COLUMNS).where(webhooks.c.project_id == project_id)
        )
        return [WebhookInfo(**row) for row in result.mappings()]

    async def add(
        self, hook_id: UUID, project_id: UUID, url: str, events: tuple[str, ...], secret: bytes
    ) -> None:
        await self._session.execute(
            insert(webhooks).values(
                id=hook_id, project_id=project_id, url=url, events=events, secret=secret
            )
        )

    async def update(
        self, hook_id: UUID, project_id: UUID, changes: dict[str, object]
    ) -> WebhookInfo | None:
        filters = (webhooks.c.id == hook_id, webhooks.c.project_id == project_id)
        if changes:
            result = await self._session.execute(
                update(webhooks).where(*filters).values(**changes).returning(*PUBLIC_COLUMNS)
            )
        else:
            result = await self._session.execute(select(*PUBLIC_COLUMNS).where(*filters))
        row = result.mappings().one_or_none()
        return WebhookInfo(**row) if row is not None else None

    async def delete(self, hook_id: UUID, project_id: UUID) -> bool:
        result = await self._session.execute(
            delete(webhooks)
            .where(webhooks.c.id == hook_id, webhooks.c.project_id == project_id)
            .returning(webhooks.c.id)
        )
        return result.scalar_one_or_none() is not None

    async def project(self, hook_id: UUID) -> UUID | None:
        return await self._session.scalar(
            select(webhooks.c.project_id).where(webhooks.c.id == hook_id)
        )

    async def exists(self, hook_id: UUID, project_id: UUID) -> bool:
        return (
            await self._session.scalar(
                select(webhooks.c.id).where(
                    webhooks.c.id == hook_id, webhooks.c.project_id == project_id
                )
            )
        ) is not None

    async def subscribers(self, project_id: UUID, event_type: str) -> list[UUID]:
        rows = await self._session.execute(
            select(webhooks.c.id, webhooks.c.events).where(
                webhooks.c.project_id == project_id, webhooks.c.active.is_(True)
            )
        )
        return [row.id for row in rows if event_type in row.events]

    async def active_target(self, hook_id: UUID) -> tuple[str, bytes] | None:
        row = (
            await self._session.execute(
                select(webhooks.c.url, webhooks.c.secret).where(
                    webhooks.c.id == hook_id, webhooks.c.active.is_(True)
                )
            )
        ).one_or_none()
        return (row.url, row.secret) if row is not None else None

    async def delete_project(self, project_id: UUID) -> None:
        await self._session.execute(delete(webhooks).where(webhooks.c.project_id == project_id))
