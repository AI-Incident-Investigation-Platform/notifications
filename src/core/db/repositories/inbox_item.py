from datetime import UTC, datetime
from uuid import UUID, uuid7

from sqlalchemy import CursorResult, delete, func, select, tuple_, update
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
                    tuple_(inbox_items.c.created_at, inbox_items.c.id) < (anchor, cursor)
                )
        result = await self._session.execute(
            query.order_by(inbox_items.c.created_at.desc(), inbox_items.c.id.desc()).limit(limit)
        )
        return [InboxItem(**row) for row in result.mappings()]

    async def unread_count(self, user_id: UUID) -> int:
        return (await self.unread_counts({user_id})).get(user_id, 0)

    async def unread_counts(self, users: set[UUID]) -> dict[UUID, int]:
        rows = await self._session.execute(
            select(inbox_items.c.user_id, func.count())
            .where(inbox_items.c.user_id.in_(users), inbox_items.c.read_at.is_(None))
            .group_by(inbox_items.c.user_id)
        )
        return dict(rows.tuples().all())

    async def mark_read(
        self, user_id: UUID, ids: tuple[UUID, ...] | None, before: datetime | None
    ) -> int:
        selection = (
            inbox_items.c.id.in_(ids) if ids is not None else inbox_items.c.created_at <= before
        )
        result = await self._session.execute(
            update(inbox_items)
            .where(inbox_items.c.user_id == user_id, inbox_items.c.read_at.is_(None), selection)
            .values(read_at=datetime.now(UTC))
        )
        assert isinstance(result, CursorResult)
        return result.rowcount

    async def delete_item(self, user_id: UUID, item_id: UUID) -> bool:
        result = await self._session.execute(
            delete(inbox_items)
            .where(inbox_items.c.user_id == user_id, inbox_items.c.id == item_id)
            .returning(inbox_items.c.id)
        )
        return result.scalar_one_or_none() is not None

    async def delete_member_items(self, project_id: UUID, user_id: UUID) -> bool:
        result = await self._session.execute(
            delete(inbox_items).where(
                inbox_items.c.project_id == project_id, inbox_items.c.user_id == user_id
            )
        )
        assert isinstance(result, CursorResult)
        return result.rowcount > 0

    async def delete_project_items(self, project_id: UUID) -> set[UUID]:
        result = await self._session.scalars(
            delete(inbox_items)
            .where(inbox_items.c.project_id == project_id)
            .returning(inbox_items.c.user_id)
        )
        return set(result)

    async def add(self, notification: NewInboxItem, users: set[UUID]) -> set[UUID]:
        if not users:
            return set()
        project = notification.project_id
        grouped = project is not None and notification.kind == "incident.created"
        result = await self._session.scalars(
            insert(inbox_items).on_conflict_do_nothing().returning(inbox_items.c.user_id),
            [
                {
                    "id": uuid7(),
                    "user_id": uid,
                    "project_id": project,
                    "source_event_id": notification.event_id,
                    "kind": notification.kind,
                    "title": notification.title,
                    "body": notification.body,
                    "target": notification.target,
                    "coalesce_key": f"{uid}:{project}:incident.created" if grouped else None,
                }
                for uid in users
            ],
        )
        return set(result)

    async def add_to_storm(self, project_id: UUID, users: set[UUID], since: datetime) -> set[UUID]:
        item = inbox_items.c
        recent = (
            select(item.id)
            .where(
                item.user_id.in_(users),
                item.project_id == project_id,
                item.kind == "incident.created",
                item.created_at >= since,
            )
            .distinct(item.user_id)
            .order_by(item.user_id, item.created_at.desc(), item.id.desc())
        )
        count = item.coalesce_count + 1
        updated = await self._session.scalars(
            update(inbox_items)
            .where(item.id.in_(recent))
            .values(
                coalesce_count=count,
                title=func.concat(count, " incidents created"),
                body=func.concat(count, " incidents were created in this project"),
            )
            .returning(item.user_id)
        )
        return set(updated)
