from datetime import UTC, datetime
from uuid import UUID, uuid7

from sqlalchemy import delete, func, or_, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.db.dto.inbox_item import InboxItem, NewInboxItem
from src.core.db.models import inbox_items


class InboxItemRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def page(
        self,
        user_id: UUID,
        unread: bool | None,
        project_id: UUID | None,
        cursor: UUID | None,
        limit: int,
    ) -> list[InboxItem]:
        query = select(inbox_items).where(inbox_items.c.user_id == user_id)
        if unread is not None:
            query = query.where(
                inbox_items.c.read_at.is_(None) if unread else inbox_items.c.read_at.is_not(None)
            )
        if project_id:
            query = query.where(inbox_items.c.project_id == project_id)
        if cursor:
            anchor = await self._session.scalar(
                select(inbox_items.c.created_at).where(
                    inbox_items.c.id == cursor, inbox_items.c.user_id == user_id
                )
            )
            if anchor:
                query = query.where(
                    or_(
                        inbox_items.c.created_at < anchor,
                        (inbox_items.c.created_at == anchor) & (inbox_items.c.id < cursor),
                    )
                )
        result = await self._session.execute(
            query.order_by(inbox_items.c.created_at.desc(), inbox_items.c.id.desc()).limit(limit)
        )
        return [InboxItem(**row) for row in result.mappings()]

    async def unread_count(self, user_id: UUID) -> int:
        count = await self._session.scalar(
            select(func.count())
            .select_from(inbox_items)
            .where(inbox_items.c.user_id == user_id, inbox_items.c.read_at.is_(None))
        )
        assert count is not None
        return count

    async def mark_read(
        self, user_id: UUID, ids: tuple[UUID, ...] | None, before: datetime | None
    ) -> int:
        selection = (
            inbox_items.c.id.in_(ids) if ids is not None else inbox_items.c.created_at <= before
        )
        result = await self._session.scalars(
            update(inbox_items)
            .where(inbox_items.c.user_id == user_id, inbox_items.c.read_at.is_(None), selection)
            .values(read_at=datetime.now(UTC))
            .returning(inbox_items.c.id)
        )
        return len(result.all())

    async def delete_item(self, user_id: UUID, item_id: UUID) -> bool:
        result = await self._session.execute(
            delete(inbox_items)
            .where(inbox_items.c.user_id == user_id, inbox_items.c.id == item_id)
            .returning(inbox_items.c.id)
        )
        return result.scalar_one_or_none() is not None

    async def delete_member_items(self, project_id: UUID, user_id: UUID) -> bool:
        result = await self._session.execute(
            delete(inbox_items)
            .where(inbox_items.c.project_id == project_id, inbox_items.c.user_id == user_id)
            .returning(inbox_items.c.id)
        )
        return result.first() is not None

    async def delete_project_items(self, project_id: UUID) -> set[UUID]:
        result = await self._session.scalars(
            delete(inbox_items)
            .where(inbox_items.c.project_id == project_id)
            .returning(inbox_items.c.user_id)
        )
        return set(result)

    async def add(self, notification: NewInboxItem, coalesce_key: str | None) -> bool:
        result = await self._session.execute(
            insert(inbox_items)
            .values(
                id=uuid7(),
                user_id=notification.user_id,
                project_id=notification.project_id,
                source_event_id=notification.event_id,
                kind=notification.kind,
                title=notification.title,
                body=notification.body,
                target=notification.target,
                coalesce_key=coalesce_key,
            )
            .on_conflict_do_nothing()
            .returning(inbox_items.c.id)
        )
        return result.scalar_one_or_none() is not None

    async def add_to_storm(self, user_id: UUID, key: str, since: datetime) -> None:
        recent = (
            await self._session.execute(
                select(inbox_items.c.id, inbox_items.c.coalesce_count)
                .where(
                    inbox_items.c.user_id == user_id,
                    inbox_items.c.coalesce_key == key,
                    inbox_items.c.created_at >= since,
                )
                .order_by(inbox_items.c.created_at.desc())
                .limit(1)
            )
        ).one_or_none()
        if recent is not None:
            count = recent.coalesce_count + 1
            await self._session.execute(
                update(inbox_items)
                .where(inbox_items.c.id == recent.id)
                .values(
                    coalesce_count=count,
                    title=f"{count} incidents created",
                    body=f"{count} incidents were created in this project",
                )
            )
